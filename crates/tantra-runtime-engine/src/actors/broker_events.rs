//! Broker execution-event plumbing for the `ExecutionActor`: the pump task that
//! forwards a reconciling stream into the actor mailbox, the broker-order index,
//! and the stream seeding helper.

use std::collections::HashMap;

use tantra_core::{ClientOrderId, Quantity};
use tantra_exec_core::{BrokerError, BrokerExecutionEvent, ExecutionStream, ReconcilingStream};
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

    /// Look up `(account, client_order_id)` by `broker_order_id` across tracked accounts.
    pub fn find_by_broker_order_id(&self, broker_order_id: &str) -> Option<(&str, ClientOrderId)> {
        self.map
            .iter()
            .find(|((_, bid), _)| bid == broker_order_id)
            .map(|((account, _), cid)| (account.as_str(), *cid))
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
        match tantra_core::AlgoId::parse(&seed.algo_id) {
            Ok(id) => stream.seed_algo_id(seed.broker_order_id.clone(), id),
            Err(_) => tracing::warn!(
                broker_order_id = %seed.broker_order_id,
                "restored order has no valid stored algo id; recovered fills may lack it"
            ),
        }
        stream.seed_known(
            seed.broker_order_id.clone(),
            seed.status,
            seed.filled,
            seed.average_price,
        );
    }
}

/// Boxed [`ExecutionStream`], so one pump type serves any broker stream.
pub struct BoxedStream(pub Box<dyn ExecutionStream>);

#[async_trait::async_trait]
impl ExecutionStream for BoxedStream {
    async fn next_event(&mut self) -> Result<BrokerExecutionEvent, BrokerError> {
        self.0.next_event().await
    }

    fn take_reconnected(&mut self) -> bool {
        self.0.take_reconnected()
    }

    fn seed_cumulative_fill(&mut self, broker_order_id: &str, filled: Quantity) {
        self.0.seed_cumulative_fill(broker_order_id, filled)
    }
}

/// Pump events from a reconciling stream into the actor mailbox until cancelled,
/// the mailbox closes, or the stream fails. `observe` sees every event before it
/// is forwarded.
pub async fn pump_events<S: ExecutionStream>(
    mut stream: ReconcilingStream<S>,
    account: &str,
    tx: &mpsc::Sender<ExecutionMsg>,
    cancel: &CancellationToken,
    observe: &(dyn Fn(&BrokerExecutionEvent) + Send + Sync),
) -> Result<(), BrokerError> {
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
                observe(&sourced.event);
                let msg = ExecutionMsg::BrokerEvent {
                    account: account.to_string(),
                    event: Box::new(sourced.event),
                    source: sourced.source,
                    reply_to: None,
                };
                // The mailbox may be parked while the actor restarts; never block a shutdown.
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Ok(()),
                    sent = tx.send(msg) => if sent.is_err() { return Ok(()) },
                }
            }
        }
    }
}

/// Pump events from a reconciling stream into the actor mailbox.
pub fn spawn_execution_pump<S: ExecutionStream + 'static>(
    stream: ReconcilingStream<S>,
    account: String,
    tx: mpsc::Sender<ExecutionMsg>,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<Result<(), BrokerError>> {
    tokio::spawn(async move { pump_events(stream, &account, &tx, &cancel, &|_| {}).await })
}
