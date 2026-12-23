//! Exit check: how much of an order can really close a held position.

use async_trait::async_trait;
use rust_decimal::Decimal;
use tantra_core::OrderRequest;
use tantra_exec_core::BrokerError;
use uuid::Uuid;

/// Compares an order with the real position state of its account.
///
/// The risk gate may let a closing order through after a daily-loss halt, but only
/// when the caller has proven the order closes a held position. This trait is that
/// proof: it reads the broker's positions and working orders, never a cache.
#[async_trait]
pub trait ExitCheck: Send + Sync {
    /// The quantity `order` may close in its account right now: the held quantity
    /// on the side the order closes, less same-side orders already working.
    /// Never negative.
    ///
    /// # Errors
    /// Any failure to learn the state (unknown account, broker error). Callers must
    /// treat an error as "cannot prove it closes" and refuse the order.
    async fn closable(&self, order: &OrderRequest) -> Result<Decimal, BrokerError>;

    /// Whether the broker's order book shows the order with this client id.
    /// `Some(true)`: shown (its quantity is counted by [`closable`](Self::closable));
    /// `Some(false)`: the broker reports no such order; `None`: cannot tell.
    ///
    /// # Errors
    /// Any failure to ask the broker; callers keep the order's hold.
    async fn locate(&self, _client_order_id: Uuid) -> Result<Option<bool>, BrokerError> {
        Ok(None)
    }
}
