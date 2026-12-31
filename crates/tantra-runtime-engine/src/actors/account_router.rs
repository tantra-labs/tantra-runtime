//! Per-account order routing for live execution.
//!
//! A single `ResilientRouter` fails over between its registered accounts, which
//! would let client A's order execute on client B's account. [`AccountRouter`]
//! therefore keeps one router per account, each holding exactly one
//! registration, and selects the router from the order's `client_id`.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tantra_core::{CancelRequest, ModifyRequest, OrderAck, OrderRequest, OrderSide};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, OrderCorrelationStore, OrderSnapshot,
    PositionSide, Product,
};
use tantra_risk::{GlobalState, HaltCause, SharedRiskEngine};

use crate::actors::exit_check::ExitCheck;
use uuid::Uuid;

/// Injected clock for live routing.
pub type LiveClock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

/// What a built route reports after reading its broker's order book.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RehydrateOutcome {
    /// Open orders now owned.
    pub owned: usize,
    /// `(account, error text)` for accounts whose order book fetch failed.
    pub failed: Vec<(String, String)>,
}

/// Port to one account's order router (built at the composition root).
///
/// The engine never names a concrete router: the server supplies an
/// implementation (for example over `ResilientRouter`) through a [`RouteBuilder`].
#[async_trait]
pub trait AccountRoute: Send + Sync {
    /// Place an order and return the broker acknowledgement.
    async fn route_order(
        &self,
        req: OrderRequest,
        product: Product,
        now: DateTime<Utc>,
    ) -> Result<OrderAck, BrokerError>;
    /// Cancel an order this route owns.
    async fn route_cancel(
        &self,
        req: &CancelRequest,
        now: DateTime<Utc>,
    ) -> Result<(), BrokerError>;
    /// Modify an order this route owns.
    async fn route_modify(
        &self,
        req: &ModifyRequest,
        now: DateTime<Utc>,
    ) -> Result<OrderAck, BrokerError>;
    /// Whether this route owns `order_id`.
    fn owns_order(&self, order_id: &str) -> bool;
    /// Rebuild ownership from the broker's order book.
    async fn rehydrate(&self) -> RehydrateOutcome;
    /// Feed a broker execution event.
    fn observe_event(&self, event: &BrokerExecutionEvent);
}

/// Builds an account's route from its (metered) executor and the shared
/// correlation store; `account` is the account name.
pub type RouteBuilder = Arc<
    dyn Fn(
            &str,
            Arc<dyn BrokerExecutor>,
            Arc<dyn OrderCorrelationStore>,
        ) -> Result<Arc<dyn AccountRoute>, BrokerError>
        + Send
        + Sync,
>;

/// One broker account to route to.
pub struct RoutedAccount {
    /// Account name; matches `OrderRequest::client_id`.
    pub account: String,
    /// The account's own executor.
    pub executor: Arc<dyn BrokerExecutor>,
    /// Builds the account's order route.
    pub route: RouteBuilder,
    /// Product for orders routed to this account.
    pub product: Product,
}

struct AccountEntry {
    router: Arc<dyn AccountRoute>,
    executor: Arc<dyn BrokerExecutor>,
    product: Product,
}

/// Executor that routes every order to the account named by its `client_id`.
pub struct AccountRouter {
    accounts: BTreeMap<String, AccountEntry>,
    risk: SharedRiskEngine,
    clock: LiveClock,
}

impl std::fmt::Debug for AccountRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountRouter")
            .field("accounts", &self.accounts.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl AccountRouter {
    /// Build one single-registration router per account.
    ///
    /// # Errors
    /// [`BrokerError::InvalidRequest`] for an empty list, an empty account name
    /// or a duplicate account name.
    pub fn new(
        accounts: Vec<RoutedAccount>,
        correlation: Arc<dyn OrderCorrelationStore>,
        risk: SharedRiskEngine,
        clock: LiveClock,
    ) -> Result<Self, BrokerError> {
        if accounts.is_empty() {
            return Err(BrokerError::InvalidRequest(
                "at least one account is required".into(),
            ));
        }
        let mut map = BTreeMap::new();
        for a in accounts {
            if a.account.is_empty() {
                return Err(BrokerError::InvalidRequest(
                    "account name must not be empty".into(),
                ));
            }
            if map.contains_key(&a.account) {
                return Err(BrokerError::InvalidRequest(format!(
                    "duplicate account name: {}",
                    a.account
                )));
            }
            let router = (a.route)(
                &a.account,
                Arc::clone(&a.executor),
                Arc::clone(&correlation),
            )?;
            map.insert(
                a.account,
                AccountEntry {
                    router,
                    executor: a.executor,
                    product: a.product,
                },
            );
        }
        Ok(Self {
            accounts: map,
            risk,
            clock,
        })
    }

    /// Rehydrate every account's router from its broker order book; returns the
    /// total number of open orders now owned.
    ///
    /// # Errors
    /// [`BrokerError::Transport`] naming the first account that failed.
    pub async fn rehydrate(&self) -> Result<usize, BrokerError> {
        let mut owned = 0;
        for (name, entry) in &self.accounts {
            let report = entry.router.rehydrate().await;
            if let Some((account, reason)) = report.failed.first() {
                return Err(BrokerError::Transport(format!(
                    "rehydrate failed for account {name} ({account}): {reason}"
                )));
            }
            owned += report.owned;
        }
        Ok(owned)
    }

    /// Feed a broker event of `account` to that account's router.
    pub fn observe_event(&self, account: &str, event: &BrokerExecutionEvent) {
        if let Some(entry) = self.accounts.get(account) {
            entry.router.observe_event(event);
        }
    }

    /// The account's own executor.
    pub fn executor(&self, account: &str) -> Option<Arc<dyn BrokerExecutor>> {
        self.accounts.get(account).map(|e| Arc::clone(&e.executor))
    }

    fn halted(&self) -> bool {
        self.risk
            .read(|e| matches!(e.global_state(), GlobalState::Halted { .. }))
    }

    /// Whether the gate is halted because of the daily-loss limit alone.
    fn halted_by_daily_loss(&self) -> bool {
        self.risk.read(|e| {
            matches!(e.global_state(), GlobalState::Halted { .. })
                && e.global_halt_cause() == Some(HaltCause::DailyLoss)
        })
    }

    /// The quantity `order` may close in its account right now.
    ///
    /// Held quantity (same instrument, the account's product, on the side the order
    /// closes) less same-side orders still working at the broker. Never below zero.
    ///
    /// The order book is read before the positions: an exit that fills between the two
    /// reads then counts as working and as no longer held, which errs on the safe side.
    /// The other order could count it as held and not working, and let a second exit
    /// sell the same shares. This assumes the broker updates positions no later than
    /// its order book.
    ///
    /// # Errors
    /// [`BrokerError::InvalidRequest`] for a missing or unknown account; any broker
    /// error from reading positions or the order book (fail closed).
    pub async fn closable(&self, order: &OrderRequest) -> Result<Decimal, BrokerError> {
        let Some(account) = order.client_id.as_deref() else {
            return Err(BrokerError::InvalidRequest(
                "order has no client_id (account)".into(),
            ));
        };
        let Some(entry) = self.accounts.get(account) else {
            return Err(BrokerError::InvalidRequest(format!(
                "unknown account: {account}"
            )));
        };
        let closes = match order.side {
            OrderSide::Sell => PositionSide::Long,
            OrderSide::Buy => PositionSide::Short,
        };
        let working: Decimal = entry
            .executor
            .fetch_order_book()
            .await?
            .iter()
            .filter(|o| {
                o.instrument == order.instrument && o.side == order.side && !o.status.is_terminal()
            })
            .map(|o| o.quantity.as_decimal() - o.filled_quantity.as_decimal())
            .filter(|rest| *rest > Decimal::ZERO)
            .sum();
        let held: Decimal = entry
            .executor
            .fetch_positions()
            .await?
            .iter()
            .filter(|p| {
                p.instrument == order.instrument && p.product == entry.product && p.side == closes
            })
            .map(|p| p.quantity.as_decimal())
            .sum();
        Ok((held - working).max(Decimal::ZERO))
    }

    /// The single account owning `order_id`: `Ok(None)` when none, error when ambiguous.
    fn owner(&self, order_id: &str) -> Result<Option<&AccountEntry>, BrokerError> {
        let mut owners = self
            .accounts
            .values()
            .filter(|e| e.router.owns_order(order_id));
        let first = owners.next();
        if owners.next().is_some() {
            return Err(BrokerError::InvalidRequest(format!(
                "order id {order_id} is ambiguous: owned by more than one account"
            )));
        }
        Ok(first)
    }
}

#[async_trait]
impl BrokerExecutor for AccountRouter {
    fn name(&self) -> &str {
        "live-accounts"
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        let Some(account) = req.client_id.clone() else {
            return Err(BrokerError::InvalidRequest(
                "order has no client_id (account)".into(),
            ));
        };
        let Some(entry) = self.accounts.get(&account) else {
            return Err(BrokerError::InvalidRequest(format!(
                "unknown account: {account}"
            )));
        };
        if self.halted() {
            // After a daily-loss halt only an order that closes a held position passes.
            let closing = self.halted_by_daily_loss()
                && self
                    .closable(&req)
                    .await
                    .is_ok_and(|room| req.quantity.as_decimal() <= room);
            if !closing {
                return Err(BrokerError::InvalidRequest("trading is halted".into()));
            }
        }
        entry
            .router
            .route_order(req, entry.product, (self.clock)())
            .await
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<(), BrokerError> {
        let order_id = req
            .order_id
            .as_ref()
            .map(|id| id.0.as_str())
            .ok_or_else(|| {
                BrokerError::InvalidRequest(
                    "cancel through the account router requires order_id".into(),
                )
            })?;
        match self.owner(order_id)? {
            Some(entry) => entry.router.route_cancel(req, (self.clock)()).await,
            None => Err(BrokerError::OrderNotFound(order_id.to_string())),
        }
    }

    async fn modify_order(&self, req: &ModifyRequest) -> Result<OrderAck, BrokerError> {
        let order_id = req
            .order_id
            .as_ref()
            .map(|id| id.0.as_str())
            .ok_or_else(|| {
                BrokerError::InvalidRequest(
                    "modify through the account router requires order_id".into(),
                )
            })?;
        let entry = self
            .owner(order_id)?
            .ok_or_else(|| BrokerError::OrderNotFound(order_id.to_string()))?;
        if self.halted() {
            return Err(BrokerError::InvalidRequest("trading is halted".into()));
        }
        entry.router.route_modify(req, (self.clock)()).await
    }

    async fn get_order_status(
        &self,
        order_id: &str,
    ) -> Result<tantra_core::OrderStatus, BrokerError> {
        if let Some(entry) = self.owner(order_id)? {
            return entry.executor.get_order_status(order_id).await;
        }
        if self.accounts.len() == 1
            && let Some(entry) = self.accounts.values().next()
        {
            return entry.executor.get_order_status(order_id).await;
        }
        Err(BrokerError::OrderNotFound(order_id.to_string()))
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        let mut all = Vec::new();
        for entry in self.accounts.values() {
            all.extend(entry.executor.fetch_order_book().await?);
        }
        Ok(all)
    }

    async fn find_by_client_order_id(
        &self,
        client_order_id: Uuid,
    ) -> Result<Option<OrderSnapshot>, BrokerError> {
        let mut first_error = None;
        for (name, entry) in &self.accounts {
            match entry
                .executor
                .find_by_client_order_id(client_order_id)
                .await
            {
                Ok(Some(snapshot)) => {
                    if !entry.router.owns_order(&snapshot.order_id) {
                        let report = entry.router.rehydrate().await;
                        if let Some((_, reason)) = report.failed.first() {
                            tracing::warn!(account = %name, %reason, "rehydrate after reconcile failed");
                        }
                    }
                    return Ok(Some(snapshot));
                }
                Ok(None) => {}
                Err(e) => {
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(None),
        }
    }
}

#[async_trait]
impl ExitCheck for AccountRouter {
    async fn closable(&self, order: &OrderRequest) -> Result<Decimal, BrokerError> {
        AccountRouter::closable(self, order).await
    }

    async fn locate(&self, client_order_id: Uuid) -> Result<Option<bool>, BrokerError> {
        Ok(Some(
            BrokerExecutor::find_by_client_order_id(self, client_order_id)
                .await?
                .is_some(),
        ))
    }
}
