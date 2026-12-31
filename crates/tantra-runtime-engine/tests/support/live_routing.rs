//! Test support: a `ResilientRouter` as the engine's `AccountRoute` port (mirrors the server adapter).
//!
//! Each account gets its own single-registration router (no failover hops), so
//! one client's order can never execute on another client's account.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tantra_core::{CancelRequest, ModifyRequest, OrderAck, OrderRequest};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, OrderCorrelationStore, Product,
};
use tantra_exec_router::{BrokerCostModel, ResilientRouter, SorConfig};
use tantra_runtime_engine::actors::{AccountRoute, RehydrateOutcome, RouteBuilder};

struct ResilientRoute(ResilientRouter);

#[async_trait]
impl AccountRoute for ResilientRoute {
    async fn route_order(
        &self,
        req: OrderRequest,
        product: Product,
        now: DateTime<Utc>,
    ) -> Result<OrderAck, BrokerError> {
        Ok(self.0.route_order(req, product, now).await?.ack)
    }

    async fn route_cancel(
        &self,
        req: &CancelRequest,
        now: DateTime<Utc>,
    ) -> Result<(), BrokerError> {
        self.0.route_cancel(req, now).await
    }

    async fn route_modify(
        &self,
        req: &ModifyRequest,
        now: DateTime<Utc>,
    ) -> Result<OrderAck, BrokerError> {
        self.0.route_modify(req, now).await
    }

    fn owns_order(&self, order_id: &str) -> bool {
        self.0.owns_order(order_id)
    }

    async fn rehydrate(&self) -> RehydrateOutcome {
        let report = self.0.rehydrate().await;
        RehydrateOutcome {
            owned: report.owned,
            failed: report.failed,
        }
    }

    fn observe_event(&self, event: &BrokerExecutionEvent) {
        self.0.observe_event(event);
    }
}

/// A [`RouteBuilder`] that routes one account through a `ResilientRouter` priced
/// by `cost`.
pub fn resilient_route_builder(cost: BrokerCostModel) -> RouteBuilder {
    Arc::new(
        move |account: &str,
              executor: Arc<dyn BrokerExecutor>,
              correlation: Arc<dyn OrderCorrelationStore>| {
            let router = ResilientRouter::new(SorConfig {
                max_failover_hops: 0,
                ..SorConfig::default()
            })
            .with_correlation_store(correlation);
            router.register(account, executor, cost)?;
            Ok(Arc::new(ResilientRoute(router)) as Arc<dyn AccountRoute>)
        },
    )
}
