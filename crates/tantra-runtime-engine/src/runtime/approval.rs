use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tantra_runtime_api::OrdersRequest;
use tantra_runtime_api::{ErrorCode, ErrorDetail};

/// Order idempotency key — a plain `String` since the old `tantra_runtime_api::OrderId`
/// newtype was removed in Phase 1.3.
type OrderId = String;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// The approval queue for order placements (E5-S4).
///
/// Sits between the REST handler and the risk stage. Placements are held here
/// until approved by an operator. Cancel and modify bypass the queue.
pub struct ApprovalQueue {
    inner: Arc<Mutex<Inner>>,
}

struct Inner {
    items: VecDeque<QueuedOrder>,
    max_size: usize,
}

struct QueuedOrder {
    id: OrderId,
    request: OrdersRequest,
    queued_at: Instant,
    status: QueueStatus,
    owner: String,
    close_only: bool,
}

/// An order an operator approved, ready for the risk stage.
#[derive(Clone, Debug)]
pub struct ApprovedOrder {
    /// The request as queued.
    pub request: OrdersRequest,
    /// The caller that placed it.
    pub owner: String,
    /// Whether it may only close a held position ([`ApprovalQueue::enqueue_close`]). The
    /// position can change while the order waits, so the risk stage must check this again.
    pub close_only: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum QueueStatus {
    Pending,
    Approved,
    Rejected,
    Expired,
}

impl ApprovalQueue {
    /// Creates a new approval queue with the given maximum size.
    pub fn new(max_size: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                items: VecDeque::new(),
                max_size,
            })),
        }
    }

    /// Returns the maximum size of the queue.
    pub fn max_size(&self) -> usize {
        self.inner.lock().unwrap().max_size
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues a new order for approval.
    ///
    /// Returns the queue position (1-indexed) on success, or an error if the queue is full.
    pub fn enqueue(&self, order_id: OrderId, request: OrdersRequest) -> Result<usize, ErrorDetail> {
        self.enqueue_owned(
            order_id,
            request,
            crate::portfolio::profile_store::DEFAULT_USER_ID,
        )
    }

    /// Queues a new order for approval, remembering the `owner` caller that placed it.
    pub fn enqueue_owned(
        &self,
        order_id: OrderId,
        request: OrdersRequest,
        owner: &str,
    ) -> Result<usize, ErrorDetail> {
        self.push(order_id, request, owner, false)
    }

    /// [`ApprovalQueue::enqueue_owned`] for an order that may only close a held position.
    pub fn enqueue_close(
        &self,
        order_id: OrderId,
        request: OrdersRequest,
        owner: &str,
    ) -> Result<usize, ErrorDetail> {
        self.push(order_id, request, owner, true)
    }

    fn push(
        &self,
        order_id: OrderId,
        request: OrdersRequest,
        owner: &str,
        close_only: bool,
    ) -> Result<usize, ErrorDetail> {
        let mut inner = self.lock();
        if inner.items.len() >= inner.max_size {
            return Err(
                ErrorDetail::new(ErrorCode::RateLimited, "approval queue is full").with_context(
                    json!({
                        "reason": "approval_queue_full",
                        "max_size": inner.max_size
                    }),
                ),
            );
        }
        let position = inner.items.len() + 1;
        inner.items.push_back(QueuedOrder {
            id: order_id,
            request,
            queued_at: Instant::now(),
            status: QueueStatus::Pending,
            owner: owner.to_string(),
            close_only,
        });
        Ok(position)
    }

    /// Queues a whole batch atomically (all-or-nothing) under one lock.
    ///
    /// Returns the 1-based queue positions, or the queue-full error when the batch does not fit.
    pub fn enqueue_all_owned(
        &self,
        batch: Vec<(OrderId, OrdersRequest)>,
        owner: &str,
    ) -> Result<Vec<usize>, ErrorDetail> {
        let mut inner = self.lock();
        if inner.items.len() + batch.len() > inner.max_size {
            return Err(
                ErrorDetail::new(ErrorCode::RateLimited, "approval queue is full").with_context(
                    json!({
                        "reason": "approval_queue_full",
                        "max_size": inner.max_size,
                        "requested": batch.len()
                    }),
                ),
            );
        }
        // A key already waiting in the queue (a double-click or retried staging) is refused
        // whole, so a basket is never queued twice.
        if let Some((dup, _)) = batch
            .iter()
            .find(|(id, _)| inner.items.iter().any(|q| q.id == *id))
        {
            return Err(ErrorDetail::new(
                ErrorCode::Conflict,
                "order key already pending approval",
            )
            .with_context(json!({"reason": "already_pending", "queue_id": dup})));
        }
        let mut positions = Vec::with_capacity(batch.len());
        for (id, request) in batch {
            positions.push(inner.items.len() + 1);
            inner.items.push_back(QueuedOrder {
                id,
                request,
                queued_at: Instant::now(),
                status: QueueStatus::Pending,
                owner: owner.to_string(),
                close_only: false,
            });
        }
        Ok(positions)
    }

    /// Get the pending queue (for display).
    pub fn pending(&self) -> Vec<Value> {
        let inner = self.lock();
        inner
            .items
            .iter()
            .map(|q| {
                let instrument = q
                    .request
                    .instrument_id
                    .as_ref()
                    .map(|id| format!("{}.{}", id.symbol(), id.exchange()));
                json!({
                    "queue_id": q.id.as_str(),
                    "instrument_id": instrument,
                    "side": q.request.side.as_deref(),
                    "qty": q.request.qty.map(|d| d.to_string()),
                    "price": q.request.price.map(|d| d.to_string()),
                    "status": q.status,
                    "queued_at": q.queued_at.elapsed().as_secs_f64(),
                })
            })
            .collect()
    }

    /// Approve the oldest pending order.
    ///
    /// Returns the approved order request, or None if no pending orders.
    /// The approved order is removed from the queue.
    pub fn approve_oldest(&self) -> Option<OrdersRequest> {
        self.approve_oldest_owned().map(|(req, _)| req)
    }

    /// [`ApprovalQueue::approve_oldest`], also returning the owning caller.
    pub fn approve_oldest_owned(&self) -> Option<(OrdersRequest, String)> {
        let mut inner = self.lock();
        let pos = inner
            .items
            .iter()
            .position(|q| q.status == QueueStatus::Pending)?;
        inner
            .items
            .remove(pos)
            .map(|item: QueuedOrder| (item.request, item.owner))
    }

    /// Reject the oldest pending order.
    ///
    /// Returns the rejected order request, or None if no pending orders.
    /// The rejected order is removed from the queue.
    pub fn reject_oldest(&self) -> Option<OrdersRequest> {
        let mut inner = self.lock();
        let pos = inner
            .items
            .iter()
            .position(|q| q.status == QueueStatus::Pending)?;
        inner
            .items
            .remove(pos)
            .map(|item: QueuedOrder| item.request)
    }

    /// Approve a specific order by queue_id.
    pub fn approve(&self, queue_id: &OrderId) -> Option<OrdersRequest> {
        self.approve_owned(queue_id).map(|a| a.request)
    }

    /// [`ApprovalQueue::approve`], also returning the owning caller and whether the order may
    /// only close a position.
    pub fn approve_owned(&self, queue_id: &OrderId) -> Option<ApprovedOrder> {
        let mut inner = self.lock();
        inner
            .items
            .iter_mut()
            .find(|q| q.id == *queue_id && q.status == QueueStatus::Pending)
            .map(|q| {
                q.status = QueueStatus::Approved;
                ApprovedOrder {
                    request: q.request.clone(),
                    owner: q.owner.clone(),
                    close_only: q.close_only,
                }
            })
    }

    /// Reject a specific order by queue_id.
    pub fn reject(&self, queue_id: &OrderId) -> Option<OrdersRequest> {
        let mut inner = self.lock();
        inner
            .items
            .iter_mut()
            .find(|q| q.id == *queue_id && q.status == QueueStatus::Pending)
            .map(|q| {
                q.status = QueueStatus::Rejected;
                q.request.clone()
            })
    }

    /// Remove expired entries (e.g. older than some TTL).
    pub fn cleanup_expired(&self, ttl: Duration) -> usize {
        let mut inner = self.lock();
        let now = Instant::now();
        let mut removed = 0;
        inner.items.retain(|q| {
            if now.duration_since(q.queued_at) > ttl {
                removed += 1;
                false
            } else {
                true
            }
        });
        removed
    }
}

impl Default for ApprovalQueue {
    fn default() -> Self {
        Self::new(100) // default max size
    }
}
