//! Exit check: how much of an order can really close a held position.

use async_trait::async_trait;
use rust_decimal::Decimal;
use tantra_core::OrderRequest;
use tantra_exec_core::BrokerError;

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
}
