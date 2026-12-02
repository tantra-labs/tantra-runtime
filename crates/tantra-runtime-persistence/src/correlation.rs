//! Durable broker-order-id to client-order-id correlation (runtime gap 0052).
//!
//! The `OrderCorrelationStore` port is synchronous and is called from inside
//! Tokio tasks (broker streams, the router), so a database-backed store must
//! never block. [`SqlxOrderCorrelationStore`] is therefore a write-through
//! cache: reads and writes hit a bounded in-memory map immediately, and each
//! mutation is queued on a bounded channel that a [`CorrelationWriter`] task
//! drains into the database.
//!
//! Durability: a write is durable once the writer has drained it. After a
//! crash the most recently queued writes may be lost; `ResilientRouter::rehydrate`
//! and exact-UUID order tags recover those attributions.

use crate::{Database, with_executor};
use chrono::{DateTime, Utc};
use sqlx::Row;
use std::sync::Arc;
use tantra_core::uuid::Uuid;
use tantra_exec_core::{
    BrokerError, CorrelationKey, InMemoryOrderCorrelationStore, OrderCorrelationStore,
};
use thiserror::Error;
use tokio::sync::mpsc;

/// Injected clock used to stamp persisted rows.
pub type CorrelationClock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

/// Correlation store errors.
#[derive(Debug, Error)]
pub enum CorrelationStoreError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// More persisted rows than the in-memory cache capacity.
    #[error("{rows} persisted correlations exceed cache capacity {capacity}")]
    CapacityExceeded {
        /// Rows found in the database.
        rows: usize,
        /// Configured cache capacity.
        capacity: usize,
    },
    /// Other store failure (corrupt row, cache rejection).
    #[error("correlation store error: {0}")]
    Store(String),
}

enum CorrelationWrite {
    Upsert {
        key: CorrelationKey,
        client_order_id: Uuid,
        at: DateTime<Utc>,
    },
    Delete {
        key: CorrelationKey,
    },
}

/// Write-through, database-backed [`OrderCorrelationStore`].
pub struct SqlxOrderCorrelationStore {
    cache: InMemoryOrderCorrelationStore,
    tx: mpsc::Sender<CorrelationWrite>,
    clock: CorrelationClock,
}

impl std::fmt::Debug for SqlxOrderCorrelationStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlxOrderCorrelationStore")
            .field("cached", &self.cache.len())
            .finish()
    }
}

/// Drains queued correlation writes into the database.
pub struct CorrelationWriter {
    db: Database,
    rx: mpsc::Receiver<CorrelationWrite>,
}

impl SqlxOrderCorrelationStore {
    /// Load persisted rows into a bounded cache and create the write queue.
    ///
    /// Spawn [`CorrelationWriter::run`] to persist subsequent mutations.
    pub async fn load(
        db: &Database,
        capacity: usize,
        queue_depth: usize,
        clock: CorrelationClock,
    ) -> Result<(Arc<Self>, CorrelationWriter), CorrelationStoreError> {
        let rows = with_executor!(db, |ex| {
            sqlx::query("SELECT account, broker_order_id, client_order_id FROM order_correlation")
                .fetch_all(ex)
                .await?
                .iter()
                .map(|r| {
                    Ok::<_, sqlx::Error>((
                        r.try_get::<String, _>("account")?,
                        r.try_get::<String, _>("broker_order_id")?,
                        r.try_get::<String, _>("client_order_id")?,
                    ))
                })
                .collect::<Result<Vec<_>, sqlx::Error>>()
        })?;
        if rows.len() > capacity {
            return Err(CorrelationStoreError::CapacityExceeded {
                rows: rows.len(),
                capacity,
            });
        }
        let cache = InMemoryOrderCorrelationStore::new(capacity);
        for (account, broker_order_id, client) in rows {
            let id = Uuid::parse_str(&client)
                .map_err(|e| CorrelationStoreError::Store(format!("bad client_order_id: {e}")))?;
            cache
                .record(&CorrelationKey::new(account, broker_order_id), id)
                .map_err(|e| CorrelationStoreError::Store(e.to_string()))?;
        }
        let (tx, rx) = mpsc::channel(queue_depth.max(1));
        Ok((
            Arc::new(Self { cache, tx, clock }),
            CorrelationWriter { db: db.clone(), rx },
        ))
    }

    fn enqueue(&self, write: CorrelationWrite) -> Result<(), BrokerError> {
        self.tx.try_send(write).map_err(|_| {
            BrokerError::Transport("order correlation write queue full/closed".to_string())
        })
    }
}

impl OrderCorrelationStore for SqlxOrderCorrelationStore {
    fn record(&self, key: &CorrelationKey, client_order_id: Uuid) -> Result<(), BrokerError> {
        self.cache.record(key, client_order_id)?;
        self.enqueue(CorrelationWrite::Upsert {
            key: key.clone(),
            client_order_id,
            at: (self.clock)(),
        })
    }

    fn resolve(&self, key: &CorrelationKey) -> Result<Option<Uuid>, BrokerError> {
        self.cache.resolve(key)
    }

    fn remove(&self, key: &CorrelationKey) -> Result<(), BrokerError> {
        self.cache.remove(key)?;
        self.enqueue(CorrelationWrite::Delete { key: key.clone() })
    }
}

impl CorrelationWriter {
    /// Apply queued writes until every sender (the store) is dropped.
    pub async fn run(mut self) -> Result<(), CorrelationStoreError> {
        while let Some(write) = self.rx.recv().await {
            match write {
                CorrelationWrite::Upsert {
                    key,
                    client_order_id,
                    at,
                } => {
                    let cid = client_order_id.to_string();
                    with_executor!(&self.db, |ex| {
                        sqlx::query(
                            "INSERT INTO order_correlation \
                             (account, broker_order_id, client_order_id, updated_at) \
                             VALUES ($1, $2, $3, $4) \
                             ON CONFLICT (account, broker_order_id) DO UPDATE SET \
                             client_order_id = excluded.client_order_id, \
                             updated_at = excluded.updated_at",
                        )
                        .bind(&key.account)
                        .bind(&key.broker_order_id)
                        .bind(&cid)
                        .bind(at)
                        .execute(ex)
                        .await
                        .map(|_| ())
                    })?;
                }
                CorrelationWrite::Delete { key } => {
                    with_executor!(&self.db, |ex| {
                        sqlx::query(
                            "DELETE FROM order_correlation \
                             WHERE account = $1 AND broker_order_id = $2",
                        )
                        .bind(&key.account)
                        .bind(&key.broker_order_id)
                        .execute(ex)
                        .await
                        .map(|_| ())
                    })?;
                }
            }
        }
        Ok(())
    }
}
