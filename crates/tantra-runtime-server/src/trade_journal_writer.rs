//! Saves closed paper trades to the trade journal (plan 0016 D).
//!
//! [`TradeJournalWriter`] is the [`ClosedLotSink`] of the shared ledger. The ledger calls it on
//! the order path under the paper exchange's locks, so it only queues; one task writes the queue
//! to the repository in order and retries failures.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tantra_core::{AccountId, PositionSide};
use tantra_ledger::performance::model::{ClosedTrade, JournalAccountId, TradeAnnotation};
use tantra_runtime_api::{ClosedLotEntry, ClosedLotSink};
use tantra_runtime_engine::exec::paper_exchange::owner_of_shared_account;
use tantra_runtime_persistence::TradeJournalRepository;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Queue size and retry timing of a [`TradeJournalWriter`].
#[derive(Debug, Clone, Copy)]
pub struct WriterConfig {
    /// Closed trades waiting to be saved. Beyond this they are dropped, logged and counted:
    /// blocking would stop order processing.
    pub capacity: usize,
    /// Delay before the first retry of a save; it doubles with each one.
    pub first_retry: Duration,
    /// Longest delay between retries.
    pub max_retry: Duration,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            capacity: 10_000,
            first_retry: Duration::from_millis(100),
            max_retry: Duration::from_secs(5),
        }
    }
}

/// Attempts at a write the database answered with an error, before the trade is given up. An
/// unreachable database is retried until it returns.
const MAX_REFUSED_ATTEMPTS: u32 = 10;

/// Seconds east of UTC for IST (+05:30).
const IST_OFFSET_SECS: i64 = 19_800;

struct QueuedTrade {
    owner: String,
    trade: ClosedTrade,
}

#[derive(Default)]
struct Counters {
    queued: AtomicU64,
    saved: AtomicU64,
    lost: AtomicU64,
}

/// Queues closed paper lots and saves them as journal trades of the account's owner.
pub struct TradeJournalWriter {
    /// `None` once shut down.
    queue: Mutex<Option<mpsc::Sender<QueuedTrade>>>,
    task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    counters: Arc<Counters>,
    boot_id: String,
    sequence: AtomicU64,
}

impl TradeJournalWriter {
    /// Starts the writer task on the current Tokio runtime.
    pub fn spawn(repository: Arc<dyn TradeJournalRepository>) -> Arc<Self> {
        Self::spawn_with(repository, WriterConfig::default())
    }

    /// [`Self::spawn`] with a queue size and retry timing.
    pub fn spawn_with(
        repository: Arc<dyn TradeJournalRepository>,
        config: WriterConfig,
    ) -> Arc<Self> {
        let (queue, waiting) = mpsc::channel(config.capacity.max(1));
        let counters = Arc::new(Counters::default());
        let task = tokio::spawn(write_all(
            repository,
            waiting,
            Arc::clone(&counters),
            config,
        ));
        let mut boot_id = uuid::Uuid::new_v4().simple().to_string();
        boot_id.truncate(12);
        Arc::new(Self {
            queue: Mutex::new(Some(queue)),
            task: tokio::sync::Mutex::new(Some(task)),
            counters,
            boot_id,
            sequence: AtomicU64::new(0),
        })
    }

    /// Trades that never reached the journal: the queue was full or closed, or the repository
    /// refused them.
    pub fn lost(&self) -> u64 {
        self.counters.lost.load(Ordering::Relaxed)
    }

    /// Accepts no more trades and saves the queued ones. Returns how many are still unsaved after
    /// `timeout`; those are abandoned.
    pub async fn shutdown(&self, timeout: Duration) -> u64 {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(mut task) = self.task.lock().await.take() else {
            return 0;
        };
        match tokio::time::timeout(timeout, &mut task).await {
            Ok(Ok(())) => return 0,
            Ok(Err(error)) => tracing::error!(%error, "the trade journal writer failed"),
            Err(_) => task.abort(),
        }
        let done = self.counters.saved.load(Ordering::Relaxed) + self.lost();
        let unsaved = self
            .counters
            .queued
            .load(Ordering::Relaxed)
            .saturating_sub(done);
        if unsaved > 0 {
            tracing::error!(unsaved, "closed trades were not saved to the trade journal");
        }
        unsaved
    }

    /// Paper fill ids restart with the process and one lot can close in parts, so neither names a
    /// trade. This id is unique across restarts, and its order is the order of closing.
    fn trade_id(&self, lot: &ClosedLotEntry) -> String {
        format!(
            "pt-{}-{}-{:08}",
            lot.matched_at.format("%Y%m%dT%H%M%S%6fZ"),
            self.boot_id,
            self.sequence.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn closed_trade(&self, account: &AccountId, lot: &ClosedLotEntry) -> ClosedTrade {
        let ist = lot.matched_at + chrono::Duration::seconds(IST_OFFSET_SECS);
        ClosedTrade {
            trade_id: self.trade_id(lot),
            instrument: lot.instrument.clone(),
            // The shared ledger opens long lots only (gap 0058 d).
            side: PositionSide::Long,
            quantity: lot.matched_quantity,
            entry_price: lot.entry_price,
            exit_price: lot.exit_price,
            realized_pnl: lot.realized_pnl,
            fees: lot.fees,
            holding_period_days: lot.holding_period_days,
            is_long_term: lot.is_long_term,
            exit_date: ist.date_naive(),
            duration_ms: u64::try_from((lot.matched_at - lot.opened_at).num_milliseconds()).ok(),
            annotation: TradeAnnotation::default(),
            account_id: Some(JournalAccountId::new(account.0.clone())),
        }
    }
}

impl ClosedLotSink for TradeJournalWriter {
    fn lots_closed(&self, account: &AccountId, lots: &[ClosedLotEntry]) {
        let Some(owner) = owner_of_shared_account(account) else {
            tracing::warn!(%account, "closed lots of an account without an owner are not journaled");
            return;
        };
        let queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        for lot in lots {
            let trade = self.closed_trade(account, lot);
            let trade_id = trade.trade_id.clone();
            // Counted first: the task may save it before `try_send` returns.
            self.counters.queued.fetch_add(1, Ordering::Relaxed);
            let sent = queue.as_ref().is_some_and(|queue| {
                queue
                    .try_send(QueuedTrade {
                        owner: owner.to_owned(),
                        trade,
                    })
                    .is_ok()
            });
            if !sent {
                self.counters.lost.fetch_add(1, Ordering::Relaxed);
                tracing::error!(%trade_id, "trade journal queue is full or closed; trade not saved");
            }
        }
    }
}

async fn write_all(
    repository: Arc<dyn TradeJournalRepository>,
    mut waiting: mpsc::Receiver<QueuedTrade>,
    counters: Arc<Counters>,
    config: WriterConfig,
) {
    while let Some(queued) = waiting.recv().await {
        let counter = if save(repository.as_ref(), &queued, config).await {
            &counters.saved
        } else {
            &counters.lost
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Whether the trade is in the journal. Retrying is safe: a trade id is stored once.
async fn save(
    repository: &dyn TradeJournalRepository,
    queued: &QueuedTrade,
    config: WriterConfig,
) -> bool {
    let trade_id = queued.trade.trade_id.as_str();
    let mut delay = config.first_retry;
    let mut refused = 0;
    loop {
        let error = match repository
            .record_closed_trade(&queued.owner, &queued.trade)
            .await
        {
            Ok(_) => return true,
            Err(error) => error,
        };
        if !error.is_unreachable() {
            refused += 1;
        }
        if !error.is_retryable() || refused >= MAX_REFUSED_ATTEMPTS {
            tracing::error!(%error, trade_id, "closed trade not saved to the trade journal");
            return false;
        }
        tracing::warn!(%error, trade_id, "saving a closed trade failed; retrying");
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(config.max_retry);
    }
}
