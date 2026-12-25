//! Saves every paper fill so open paper lots survive a restart (runtime gap 0058).
//!
//! [`PaperFillWriter`] is the [`FillSink`] of the shared ledger. The ledger calls it on the order
//! path, so it only queues; one task writes the queue to the repository in order.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tantra_core::FillReport;
use tantra_runtime_api::FillSink;
use tantra_runtime_persistence::{PaperFillRepository, PaperFillStoreError};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Queue size and retry timing of a [`PaperFillWriter`].
#[derive(Debug, Clone, Copy)]
pub struct PaperFillWriterConfig {
    /// Fills waiting to be saved. Beyond this they are dropped, logged and counted.
    pub capacity: usize,
    /// Delay before the first retry of a save; it doubles with each one.
    pub first_retry: Duration,
    /// Longest delay between retries.
    pub max_retry: Duration,
}

impl Default for PaperFillWriterConfig {
    fn default() -> Self {
        Self {
            capacity: 4096,
            first_retry: Duration::from_millis(50),
            max_retry: Duration::from_secs(2),
        }
    }
}

/// Attempts at a save that failed with a database error, before the fill is given up.
const MAX_ATTEMPTS: u32 = 5;

#[derive(Default)]
struct Counters {
    queued: AtomicU64,
    saved: AtomicU64,
    lost: AtomicU64,
}

/// Queues paper fills and saves them to the paper fill store.
pub struct PaperFillWriter {
    /// `None` once closed.
    queue: Mutex<Option<mpsc::Sender<FillReport>>>,
    task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    counters: Arc<Counters>,
}

impl PaperFillWriter {
    /// Starts the writer task on the current Tokio runtime.
    pub fn spawn(repository: Arc<dyn PaperFillRepository>) -> Arc<Self> {
        Self::spawn_with(repository, PaperFillWriterConfig::default())
    }

    /// [`Self::spawn`] with a queue size and retry timing.
    pub fn spawn_with(
        repository: Arc<dyn PaperFillRepository>,
        config: PaperFillWriterConfig,
    ) -> Arc<Self> {
        let (queue, waiting) = mpsc::channel(config.capacity.max(1));
        let counters = Arc::new(Counters::default());
        let task = tokio::spawn(write_all(
            repository,
            waiting,
            Arc::clone(&counters),
            config,
        ));
        Arc::new(Self {
            queue: Mutex::new(Some(queue)),
            task: tokio::sync::Mutex::new(Some(task)),
            counters,
        })
    }

    /// Accepts no more fills and saves the queued ones. Returns how many are still unsaved after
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
            Ok(Err(error)) => tracing::error!(%error, "the paper fill writer failed"),
            Err(_) => task.abort(),
        }
        let unsaved = self.queued().saturating_sub(self.saved() + self.lost());
        if unsaved > 0 {
            tracing::error!(unsaved, "paper fills were not saved");
        }
        unsaved
    }

    /// Fills accepted into the queue.
    pub fn queued(&self) -> u64 {
        self.counters.queued.load(Ordering::Relaxed)
    }

    /// Fills now in the store.
    pub fn saved(&self) -> u64 {
        self.counters.saved.load(Ordering::Relaxed)
    }

    /// Fills that never reached the store: the queue was full or closed, or the save failed.
    pub fn lost(&self) -> u64 {
        self.counters.lost.load(Ordering::Relaxed)
    }
}

impl FillSink for PaperFillWriter {
    fn fill_recorded(&self, fill: &FillReport) {
        let queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        let sent = queue
            .as_ref()
            .is_some_and(|queue| queue.try_send(fill.clone()).is_ok());
        if sent {
            self.counters.queued.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counters.lost.fetch_add(1, Ordering::Relaxed);
            tracing::error!(fill_id = %fill.fill_id, "paper fill queue is full or closed; fill not saved");
        }
    }
}

async fn write_all(
    repository: Arc<dyn PaperFillRepository>,
    mut waiting: mpsc::Receiver<FillReport>,
    counters: Arc<Counters>,
    config: PaperFillWriterConfig,
) {
    while let Some(fill) = waiting.recv().await {
        let counter = if save(repository.as_ref(), &fill, config).await {
            &counters.saved
        } else {
            &counters.lost
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Whether the fill is in the store. Retrying is safe: a fill id is stored once.
async fn save(
    repository: &dyn PaperFillRepository,
    fill: &FillReport,
    config: PaperFillWriterConfig,
) -> bool {
    let mut delay = config.first_retry;
    let mut attempt = 1;
    loop {
        let error = match repository.record(fill).await {
            Ok(_) => return true,
            Err(error) => error,
        };
        let retryable = matches!(error, PaperFillStoreError::Database(_));
        if !retryable || attempt >= MAX_ATTEMPTS {
            tracing::error!(%error, fill_id = %fill.fill_id, "paper fill not saved");
            return false;
        }
        tracing::warn!(%error, fill_id = %fill.fill_id, "saving a paper fill failed; retrying");
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(config.max_retry);
        attempt += 1;
    }
}
