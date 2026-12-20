//! Broker execution-event plumbing for the `ExecutionActor`: the pump task that
//! forwards a reconciling stream into the actor mailbox, the broker-order index,
//! and the stream seeding helper.

use std::collections::HashMap;

use tantra_core::ClientOrderId;
use tantra_exec_core::{BrokerError, ExecutionStream, ReconcilingStream};
use tantra_ledger::oms::{OrderError, OrderStatus};
use tantra_runtime_persistence::KnownOrderSeed;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::actors::messages::ExecutionMsg;

/// Default capacity of the `(account, broker_order_id)` index.
pub const DEFAULT_BROKER_INDEX_CAPACITY: usize = 16_384;

/// Result of the `ExecutionActor` handling one broker event.
#[derive(Debug, Clone, PartialEq)]
pub enum BrokerEventOutcome {
    /// Fill applied to the OMS.
    FillApplied {
        client_order_id: ClientOrderId,
        state: OrderStatus,
    },
    /// Fill arrived after the order was cancelled/expired (cancel-vs-fill
    /// race): accounted for, terminal state unchanged.
    FillLate {
        client_order_id: ClientOrderId,
        state: OrderStatus,
        filled_quantity: tantra_core::Quantity,
    },
    /// Fill already seen (idempotent replay).
    FillDuplicate {
        client_order_id: ClientOrderId,
        state: OrderStatus,
    },
    /// Order acknowledged.
    Acknowledged {
        client_order_id: ClientOrderId,
        state: OrderStatus,
    },
    /// Order cancelled.
    Cancelled { client_order_id: ClientOrderId },
    /// Order rejected.
    Rejected { client_order_id: ClientOrderId },
    /// Broker order id is not known to this actor.
    Unattributed { broker_order_id: Option<String> },
    /// The actor has no OMS attached.
    NoOms,
    /// OMS refused the transition.
    Failed {
        client_order_id: ClientOrderId,
        error: OrderError,
    },
}

/// Bounded `(account, broker_order_id) -> ClientOrderId` index.
#[derive(Debug)]
pub struct BrokerOrderIndex {
    map: HashMap<(String, String), ClientOrderId>,
    capacity: usize,
}

impl BrokerOrderIndex {
    /// Create an index holding at most `capacity` entries.
    pub fn new(capacity: usize) -> Self {
        Self {
            map: HashMap::new(),
            capacity,
        }
    }

    /// Insert a mapping. Returns false (and refuses) when full and the key is new.
    pub fn insert(&mut self, account: &str, broker_order_id: &str, cid: ClientOrderId) -> bool {
        let key = (account.to_string(), broker_order_id.to_string());
        if !self.map.contains_key(&key) && self.map.len() >= self.capacity {
            return false;
        }
        self.map.insert(key, cid);
        true
    }

    /// Look up a client order id.
    pub fn get(&self, account: &str, broker_order_id: &str) -> Option<ClientOrderId> {
        self.map
            .get(&(account.to_string(), broker_order_id.to_string()))
            .copied()
    }

    /// Remove a mapping.
    pub fn remove(&mut self, account: &str, broker_order_id: &str) -> Option<ClientOrderId> {
        self.map
            .remove(&(account.to_string(), broker_order_id.to_string()))
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// True when empty.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

/// Seed a reconciling stream with restored orders so replays are deduplicated.
pub fn seed_stream<'a, S: ExecutionStream>(
    stream: &mut ReconcilingStream<S>,
    seeds: impl IntoIterator<Item = &'a KnownOrderSeed>,
) {
    for seed in seeds {
        stream.seed_known(
            seed.broker_order_id.clone(),
            seed.status,
            seed.filled,
            seed.average_price,
        );
    }
}

/// Pump events from a reconciling stream into the actor mailbox.
pub fn spawn_execution_pump<S: ExecutionStream + 'static>(
    mut stream: ReconcilingStream<S>,
    account: String,
    tx: mpsc::Sender<ExecutionMsg>,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<Result<(), BrokerError>> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                res = stream.next_sourced() => {
                    let sourced = match res {
                        Ok(s) => s,
                        Err(error) => {
                            tracing::error!(%error, %account, "execution stream failed; pump stopped");
                            return Err(error);
                        }
                    };
                    let msg = ExecutionMsg::BrokerEvent {
                        account: account.clone(),
                        event: Box::new(sourced.event),
                        source: sourced.source,
                        reply_to: None,
                    };
                    if tx.send(msg).await.is_err() {
                        return Ok(());
                    }
                }
            }
        }
    })
}
