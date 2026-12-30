//! Caller-scoped portfolio reader for the chat tools (`docs/gaps/0040` item 3, plan 0014 A4).
//!
//! The shared OMS ledger holds every caller's paper account, so a bare ledger reader would leak
//! tenants into the chat tools. [`CallerPortfolioReader`] instead resolves each tool call's
//! chat session to its caller through [`SessionCallers`] (filled by the chat WebSocket) and
//! serves only:
//!
//! - that caller's paper-ledger account (`rest-api` for the default user, `rest-api:<caller>`
//!   otherwise), and
//! - that caller's stored portfolios, exposed as accounts named `portfolio:<portfolio_id>/<id>`.
//!
//! Everything fails closed: an unscoped call, an unregistered session, or any account id that is
//! neither the caller's ledger account nor one of their stored accounts is refused.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tantra_agent_chat_tools::ports::error::PortError;
use tantra_agent_chat_tools::ports::portfolio::{
    AccountSummary, DateRange, OrderFilter, PortfolioReader,
};
use tantra_agent_core::SessionId;
use tantra_core::{
    AccountId, ClientOrderId, InstrumentId, LotId, Money, OrderSide, OrderStatus, PositionSide,
    Quantity, TimeInForce,
};
use tantra_ledger::TaxLot;
use tantra_ledger::repository::{OrderRecord, PositionRecord};
use tokio::sync::RwLock;
use uuid::Uuid;

use tantra_runtime_persistence::portfolios::{
    ManualOrderRecord, PortfolioAccountRecord, PortfolioDocument, PortfolioError,
    PortfolioRepository,
};

/// Upper bound on concurrently tracked chat sessions.
pub const MAX_TRACKED_SESSIONS: usize = 4096;

const UNSCOPED: &str =
    "portfolio tools need a chat session bound to a caller (tantra-runtime docs/gaps/0043)";
const PORTFOLIO_PREFIX: &str = "portfolio:";

/// Live registry mapping chat sessions to the caller that owns them.
#[derive(Default)]
pub struct SessionCallers {
    inner: RwLock<HashMap<SessionId, (String, usize)>>,
}

impl SessionCallers {
    /// Empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Binds `session` to `caller` (refcounted). Returns `false` when the session is already
    /// bound to a different caller or the registry is full; nothing is rebound.
    pub async fn register(&self, session: SessionId, caller: &str) -> bool {
        let mut map = self.inner.write().await;
        if let Some((owner, count)) = map.get_mut(&session) {
            if owner == caller {
                *count += 1;
                return true;
            }
            return false;
        }
        if map.len() >= MAX_TRACKED_SESSIONS {
            return false;
        }
        map.insert(session, (caller.to_owned(), 1));
        true
    }

    /// Drops one reference to `session`, removing the binding at zero.
    pub async fn unregister(&self, session: SessionId) {
        let mut map = self.inner.write().await;
        if let Some((_, count)) = map.get_mut(&session) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                map.remove(&session);
            }
        }
    }

    /// A guard that releases one reference to `session` when dropped, so a cancelled future
    /// cannot leak a registry slot (gap 0043 item 8). The caller must have registered `session`
    /// first; the guard owns that one reference.
    pub fn guard(self: &Arc<Self>, session: SessionId) -> SessionBinding {
        SessionBinding {
            callers: Arc::clone(self),
            session,
        }
    }

    /// The caller bound to `session`, if any.
    pub async fn caller_of(&self, session: SessionId) -> Option<String> {
        self.inner
            .read()
            .await
            .get(&session)
            .map(|(caller, _)| caller.clone())
    }
}

/// Owns one reference of a [`SessionCallers`] binding and releases it on drop.
pub struct SessionBinding {
    callers: Arc<SessionCallers>,
    session: SessionId,
}

impl Drop for SessionBinding {
    fn drop(&mut self) {
        let callers = Arc::clone(&self.callers);
        let session = self.session;
        // `unregister` is async; without a runtime (shutdown) the process is ending anyway.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move { callers.unregister(session).await });
        }
    }
}

/// Multi-tenant [`PortfolioReader`]: unscoped calls are refused; `scoped(Some(session))` yields a
/// reader limited to the session's caller.
pub struct CallerPortfolioReader {
    ledger: Arc<dyn PortfolioReader>,
    callers: Arc<SessionCallers>,
    portfolios: Option<Arc<dyn PortfolioRepository>>,
}

impl CallerPortfolioReader {
    /// Wraps the shared `ledger` reader.
    pub fn new(
        ledger: Arc<dyn PortfolioReader>,
        callers: Arc<SessionCallers>,
        portfolios: Option<Arc<dyn PortfolioRepository>>,
    ) -> Self {
        Self {
            ledger,
            callers,
            portfolios,
        }
    }
}

fn unscoped<T>() -> Result<T, PortError> {
    Err(PortError::unavailable(UNSCOPED))
}

#[async_trait]
impl PortfolioReader for CallerPortfolioReader {
    async fn accounts(&self) -> Result<Vec<AccountSummary>, PortError> {
        unscoped()
    }
    async fn positions(&self, _account: &AccountId) -> Result<Vec<PositionRecord>, PortError> {
        unscoped()
    }
    async fn tax_lots(
        &self,
        _account: &AccountId,
        _instrument: &InstrumentId,
    ) -> Result<Vec<TaxLot>, PortError> {
        unscoped()
    }
    async fn cash(&self, _account: &AccountId) -> Result<Vec<Money>, PortError> {
        unscoped()
    }
    async fn orders(
        &self,
        _account: &AccountId,
        _filter: OrderFilter,
    ) -> Result<Vec<OrderRecord>, PortError> {
        unscoped()
    }
    async fn realized_pnl(
        &self,
        _account: &AccountId,
        _range: DateRange,
    ) -> Result<Money, PortError> {
        unscoped()
    }

    async fn scoped(
        &self,
        session: Option<SessionId>,
    ) -> Result<Option<Arc<dyn PortfolioReader>>, PortError> {
        let Some(id) = session else {
            return unscoped();
        };
        let Some(caller) = self.callers.caller_of(id).await else {
            return Err(PortError::unavailable("chat session has no bound caller"));
        };
        Ok(Some(Arc::new(ScopedPortfolioReader {
            ledger_account: crate::exec::paper_exchange::shared_account_id_for(&caller),
            caller,
            ledger: Arc::clone(&self.ledger),
            portfolios: self.portfolios.clone(),
        })))
    }
}

struct ScopedPortfolioReader {
    caller: String,
    ledger_account: AccountId,
    ledger: Arc<dyn PortfolioReader>,
    portfolios: Option<Arc<dyn PortfolioRepository>>,
}

/// Latest trade time of a stored document. Stored documents carry no update time, so the epoch
/// stands in when there are no trades.
fn doc_timestamp(doc: &PortfolioDocument) -> DateTime<Utc> {
    doc.trades
        .iter()
        .map(|t| t.timestamp)
        .max()
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
}

fn not_found(account: &AccountId) -> PortError {
    PortError::not_found(format!("account {account} not found"))
}

impl ScopedPortfolioReader {
    async fn stored(&self) -> Result<Vec<(String, PortfolioDocument)>, PortError> {
        let Some(repo) = &self.portfolios else {
            return Ok(Vec::new());
        };
        let metas = repo
            .list(&self.caller)
            .await
            .map_err(|e| PortError::internal(e.to_string()))?;
        let mut out = Vec::with_capacity(metas.len());
        for meta in metas {
            match repo.get(&self.caller, &meta.portfolio_id).await {
                Ok(doc) => out.push((meta.portfolio_id, doc)),
                // Deleted between `list` and `get`.
                Err(PortfolioError::NotFound) => {}
                Err(e) => return Err(PortError::internal(e.to_string())),
            }
        }
        Ok(out)
    }

    /// `Ok(None)` when `account` is not a stored-portfolio id.
    async fn stored_doc_and_account(
        &self,
        account: &AccountId,
    ) -> Result<Option<(PortfolioDocument, PortfolioAccountRecord, DateTime<Utc>)>, PortError> {
        let Some(rest) = account.as_str().strip_prefix(PORTFOLIO_PREFIX) else {
            return Ok(None);
        };
        let Some((pid, acct_id)) = rest.split_once('/') else {
            return Err(not_found(account));
        };
        let Some(repo) = &self.portfolios else {
            return Err(not_found(account));
        };
        let mut doc = match repo.get(&self.caller, pid).await {
            Ok(doc) => doc,
            Err(PortfolioError::NotFound | PortfolioError::InvalidPortfolioId) => {
                return Err(not_found(account));
            }
            Err(e) => return Err(PortError::internal(e.to_string())),
        };
        let at = doc_timestamp(&doc);
        let Some(idx) = doc.accounts.iter().position(|a| a.id == acct_id) else {
            return Err(not_found(account));
        };
        let acct = doc.accounts.swap_remove(idx);
        Ok(Some((doc, acct, at)))
    }

    /// `Ok(None)` when `account` is not a stored-portfolio id.
    async fn stored_account(
        &self,
        account: &AccountId,
    ) -> Result<Option<(PortfolioAccountRecord, DateTime<Utc>)>, PortError> {
        Ok(self
            .stored_doc_and_account(account)
            .await?
            .map(|(_, acct, at)| (acct, at)))
    }

    fn require_ledger(&self, account: &AccountId) -> Result<(), PortError> {
        if *account == self.ledger_account {
            Ok(())
        } else {
            Err(not_found(account))
        }
    }
}

#[async_trait]
impl PortfolioReader for ScopedPortfolioReader {
    async fn accounts(&self) -> Result<Vec<AccountSummary>, PortError> {
        let mut out: Vec<AccountSummary> = self
            .ledger
            .accounts()
            .await?
            .into_iter()
            .filter(|a| a.account_id == self.ledger_account)
            .collect();
        for (pid, doc) in self.stored().await? {
            let at = doc_timestamp(&doc);
            for acct in doc.accounts {
                out.push(AccountSummary {
                    account_id: AccountId::from(format!("{PORTFOLIO_PREFIX}{pid}/{}", acct.id)),
                    algo_id: None,
                    cash: acct.cash,
                    status: format!("portfolio:{pid}"),
                    updated_at: at,
                });
            }
        }
        Ok(out)
    }

    async fn positions(&self, account: &AccountId) -> Result<Vec<PositionRecord>, PortError> {
        if let Some((doc, acct, at)) = self.stored_doc_and_account(account).await? {
            let lots = reconstruct_fifo_lots(account, &acct, &doc, at);
            let mut lots_by_inst: HashMap<InstrumentId, Vec<TaxLot>> = HashMap::new();
            for lot in lots {
                lots_by_inst
                    .entry(lot.instrument.clone())
                    .or_default()
                    .push(lot);
            }
            return Ok(acct
                .positions
                .into_iter()
                .map(|held| {
                    let p = held.position;
                    let pos_lots = lots_by_inst.remove(&p.instrument).unwrap_or_default();
                    PositionRecord {
                        account_id: account.clone(),
                        instrument: p.instrument,
                        side: p.side,
                        quantity: p.quantity,
                        avg_price: p.avg_price,
                        realized_pnl: p.realized_pnl,
                        unrealized_pnl: p.unrealized_pnl,
                        lots: pos_lots,
                        updated_at: at,
                    }
                })
                .collect());
        }
        self.require_ledger(account)?;
        self.ledger.positions(account).await
    }

    async fn tax_lots(
        &self,
        account: &AccountId,
        instrument: &InstrumentId,
    ) -> Result<Vec<TaxLot>, PortError> {
        if let Some((doc, acct, at)) = self.stored_doc_and_account(account).await? {
            let lots = reconstruct_fifo_lots(account, &acct, &doc, at)
                .into_iter()
                .filter(|lot| &lot.instrument == instrument)
                .collect();
            return Ok(lots);
        }
        self.require_ledger(account)?;
        self.ledger.tax_lots(account, instrument).await
    }

    async fn cash(&self, account: &AccountId) -> Result<Vec<Money>, PortError> {
        if let Some((acct, _)) = self.stored_account(account).await? {
            return Ok(vec![acct.cash]);
        }
        self.require_ledger(account)?;
        self.ledger.cash(account).await
    }

    async fn orders(
        &self,
        account: &AccountId,
        filter: OrderFilter,
    ) -> Result<Vec<OrderRecord>, PortError> {
        if let Some((doc, _, _)) = self.stored_doc_and_account(account).await? {
            let mut out: Vec<OrderRecord> = doc
                .orders
                .iter()
                .map(|order| map_manual_order(account, order))
                .filter(|order| {
                    filter
                        .instrument
                        .as_ref()
                        .is_none_or(|inst| &order.instrument == inst)
                })
                .filter(|order| filter.status.is_none_or(|s| order.status == s))
                .filter(|order| !filter.active_only || order.is_active())
                .collect();
            if let Some(limit) = filter.limit {
                out.truncate(limit);
            }
            return Ok(out);
        }
        self.require_ledger(account)?;
        self.ledger.orders(account, filter).await
    }

    async fn realized_pnl(
        &self,
        account: &AccountId,
        range: DateRange,
    ) -> Result<Money, PortError> {
        if let Some((acct, _)) = self.stored_account(account).await? {
            if range.start.is_some() || range.end.is_some() {
                return Err(PortError::unavailable(
                    "stored portfolios keep no dated realized PnL",
                ));
            }
            let sum = acct
                .positions
                .iter()
                .map(|h| h.position.realized_pnl.amount())
                .sum();
            return Ok(Money::new(sum, acct.currency));
        }
        self.require_ledger(account)?;
        self.ledger.realized_pnl(account, range).await
    }
}

fn map_manual_order(account: &AccountId, order: &ManualOrderRecord) -> OrderRecord {
    let client_order_id = order.id.parse::<ClientOrderId>().unwrap_or_else(|_| {
        ClientOrderId::new(Uuid::new_v5(&Uuid::NAMESPACE_OID, order.id.as_bytes()))
    });
    let filled_quantity = if order.status == OrderStatus::Filled {
        order.quantity
    } else {
        Quantity::ZERO
    };
    let created_at = order
        .created_on
        .and_hms_opt(0, 0, 0)
        .map_or(DateTime::<Utc>::UNIX_EPOCH, |dt| dt.and_utc());
    let updated_at = order
        .filled_on
        .unwrap_or(order.created_on)
        .and_hms_opt(0, 0, 0)
        .map_or(DateTime::<Utc>::UNIX_EPOCH, |dt| dt.and_utc());
    OrderRecord {
        client_order_id,
        broker_order_id: Some(order.id.clone()),
        algo_id: None,
        account_id: account.clone(),
        instrument: order.instrument.clone(),
        side: order.side,
        order_type: order.order_type,
        time_in_force: TimeInForce::Day,
        price: order.filled_price,
        quantity: order.quantity,
        filled_quantity,
        avg_fill_price: order.filled_price,
        status: order.status,
        created_at,
        updated_at,
        product: None,
        variety: None,
        trigger_price: None,
    }
}

fn reconstruct_fifo_lots(
    account: &AccountId,
    acct: &PortfolioAccountRecord,
    doc: &PortfolioDocument,
    at: DateTime<Utc>,
) -> Vec<TaxLot> {
    let mut trades: Vec<_> = doc
        .trades
        .iter()
        .filter(|t| t.account_id.as_deref().is_none_or(|id| id == acct.id))
        .collect();

    if trades.is_empty() {
        return acct
            .positions
            .iter()
            .filter(|held| held.position.quantity.is_positive())
            .map(|held| {
                let p = &held.position;
                TaxLot {
                    lot_id: LotId::new(format!("pos:{}:{}", acct.id, p.instrument)),
                    account_id: account.clone(),
                    instrument: p.instrument.clone(),
                    side: p.side,
                    entry_price: p.avg_price,
                    quantity: p.quantity,
                    remaining_quantity: p.quantity,
                    entry_date: at.date_naive(),
                    created_at: at,
                    cost_basis: Money::new(
                        p.avg_price.as_decimal() * p.quantity.as_decimal(),
                        acct.currency,
                    ),
                }
            })
            .collect();
    }

    trades.sort_by(|a, b| {
        a.timestamp
            .cmp(&b.timestamp)
            .then_with(|| a.fill_id.cmp(&b.fill_id))
    });

    let mut open_lots: HashMap<InstrumentId, VecDeque<TaxLot>> = HashMap::new();
    for (idx, trade) in trades.into_iter().enumerate() {
        let trade_side = match trade.side {
            OrderSide::Buy => PositionSide::Long,
            OrderSide::Sell => PositionSide::Short,
        };
        let queue = open_lots.entry(trade.instrument.clone()).or_default();
        let mut rem = trade.quantity.as_decimal();

        while rem > Decimal::ZERO {
            let Some(front) = queue.front_mut() else {
                break;
            };
            if front.side == trade_side {
                break;
            }
            let lot_rem = front.remaining_quantity.as_decimal();
            if lot_rem <= rem {
                rem -= lot_rem;
                queue.pop_front();
            } else {
                front.remaining_quantity = Quantity::new(lot_rem - rem);
                rem = Decimal::ZERO;
            }
        }

        if rem > Decimal::ZERO {
            let rem_qty = Quantity::new(rem);
            let lot_id = if trade.fill_id.is_empty() {
                LotId::new(format!("lot:{idx}"))
            } else {
                LotId::new(format!("lot:{}", trade.fill_id))
            };
            queue.push_back(TaxLot {
                lot_id,
                account_id: account.clone(),
                instrument: trade.instrument.clone(),
                side: trade_side,
                entry_price: trade.price,
                quantity: rem_qty,
                remaining_quantity: rem_qty,
                entry_date: trade.timestamp.date_naive(),
                created_at: trade.timestamp,
                cost_basis: Money::new(trade.price.as_decimal() * rem, acct.currency),
            });
        }
    }

    open_lots.into_values().flatten().collect()
}
