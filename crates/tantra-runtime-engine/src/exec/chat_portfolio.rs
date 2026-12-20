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

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tantra_agent_chat_tools::ports::error::PortError;
use tantra_agent_chat_tools::ports::portfolio::{
    AccountSummary, DateRange, OrderFilter, PortfolioReader,
};
use tantra_agent_core::SessionId;
use tantra_core::{AccountId, InstrumentId, Money};
use tantra_ledger::TaxLot;
use tantra_ledger::repository::{OrderRecord, PositionRecord};
use tokio::sync::RwLock;

use tantra_runtime_persistence::portfolios::{
    PortfolioAccountRecord, PortfolioDocument, PortfolioError, PortfolioRepository,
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
    async fn stored_account(
        &self,
        account: &AccountId,
    ) -> Result<Option<(PortfolioAccountRecord, DateTime<Utc>)>, PortError> {
        let Some(rest) = account.as_str().strip_prefix(PORTFOLIO_PREFIX) else {
            return Ok(None);
        };
        let Some((pid, acct_id)) = rest.split_once('/') else {
            return Err(not_found(account));
        };
        let Some(repo) = &self.portfolios else {
            return Err(not_found(account));
        };
        let doc = match repo.get(&self.caller, pid).await {
            Ok(doc) => doc,
            Err(PortfolioError::NotFound | PortfolioError::InvalidPortfolioId) => {
                return Err(not_found(account));
            }
            Err(e) => return Err(PortError::internal(e.to_string())),
        };
        let at = doc_timestamp(&doc);
        match doc.accounts.into_iter().find(|a| a.id == acct_id) {
            Some(acct) => Ok(Some((acct, at))),
            None => Err(not_found(account)),
        }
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
        if let Some((acct, at)) = self.stored_account(account).await? {
            return Ok(acct
                .positions
                .into_iter()
                .map(|held| {
                    let p = held.position;
                    PositionRecord {
                        account_id: account.clone(),
                        instrument: p.instrument,
                        side: p.side,
                        quantity: p.quantity,
                        avg_price: p.avg_price,
                        realized_pnl: p.realized_pnl,
                        unrealized_pnl: p.unrealized_pnl,
                        lots: Vec::new(),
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
        if self.stored_account(account).await?.is_some() {
            return Err(PortError::unavailable(
                "stored portfolios keep no tax lots (tantra-runtime docs/gaps/0043)",
            ));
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
        if self.stored_account(account).await?.is_some() {
            return Err(PortError::unavailable(
                "stored portfolios have no orders; orders live on the paper-ledger account",
            ));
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
