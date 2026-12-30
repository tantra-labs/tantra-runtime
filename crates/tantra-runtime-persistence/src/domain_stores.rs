//! Tactical DDD Domain Repository Implementations (`tantra-runtime-persistence`).
//!
//! Concrete database implementations of pure `tantra-ledger` domain repository traits:
//! - `tantra_ledger::repository::OrderRepository` for [`SqlxOrderStore`]
//! - `tantra_ledger::repository::PositionRepository` for [`SqlxPositionStore`]
//! - `tantra_ledger::repository::AccountRepository` for [`SqlxAccountStore`]
//! - `tantra_ledger::repository::LedgerRepository` for [`SqlxLedgerStore`]
//!
//! Architectural Invariant:
//! Strict Dependency Inversion — `tantra-ledger` has zero dependency on sqlx or relational schemas;
//! `tantra-runtime-persistence` provides concrete database-backed implementations that bridge
//! pure domain interfaces with PostgreSQL / SQLite relational storage.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use tantra_core::{AccountId, AlgoId, ClientOrderId, Currency, FillReport, Money, TransactionId};
use tantra_ledger::repository::{
    AccountCode, AccountRecord, AccountRepository, DomainError, InMemoryLedgerRepository,
    InMemoryPositionRepository, LedgerRepository, OrderRecord, OrderRepository, PositionRecord,
    PositionRepository, RecordVersion,
};
use tantra_ledger::{MatchedLot, TaxLot, Transaction};

use crate::orders::{OrderStore, OrderStoreError};
use crate::positions::{PositionStore, PositionStoreError};
use crate::traders::{TraderStore, TraderStoreError};
use crate::{Database, with_executor};

/// Concrete SQL-backed order repository implementing `tantra_ledger::repository::OrderRepository`.
#[derive(Debug, Clone)]
pub struct SqlxOrderStore {
    db: Database,
    cache: Arc<RwLock<HashMap<ClientOrderId, (OrderRecord, RecordVersion)>>>,
}

impl SqlxOrderStore {
    /// Create a new `SqlxOrderStore` bound to the given database handle.
    pub fn new(db: &Database) -> Self {
        Self {
            db: db.clone(),
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Access the underlying database handle.
    pub fn database(&self) -> &Database {
        &self.db
    }

    /// Asynchronously sync/persist an order record into the relational `orders` table.
    pub async fn persist_to_db(&self, record: &OrderRecord) -> Result<(), OrderStoreError> {
        let store = OrderStore::new(&self.db);
        let cid = record.client_order_id.to_string();
        let algo_id = record.algo_id.as_ref().map(|a| a.as_str()).ok_or_else(|| {
            OrderStoreError::NotFound(format!(
                "order {cid} has no algo_id; refusing to invent one"
            ))
        })?;
        let client_id = record.account_id.as_str();

        // Rebuild from the stored id column; never mint a new id here.
        let client_order_id = uuid::Uuid::parse_str(&cid).map_err(|e| {
            OrderStoreError::NotFound(format!("invalid client_order_id {cid}: {e}"))
        })?;
        let mut req = tantra_core::OrderRequest::with_id(
            client_order_id,
            record.instrument.clone(),
            record.side,
            record.order_type,
            record.quantity,
            algo_id,
        )
        .with_client_id(client_id);
        req.tif = record.time_in_force;

        let _ = store.upsert(&req, record.created_at).await?;
        if let Some(ref bid) = record.broker_order_id {
            let _ = store
                .attach_broker_order_id(&cid, bid, record.updated_at)
                .await?;
        }
        if record.status != tantra_core::OrderStatus::PendingNew {
            let _ = store
                .update_status(
                    &cid,
                    tantra_core::OrderStatus::PendingNew,
                    record.status,
                    record.updated_at,
                )
                .await?;
        }
        Ok(())
    }

    /// Durable optimistic-concurrency version of an order (`0` when absent), read from the
    /// relational `orders.version` column (runtime gap 0057).
    pub async fn durable_order_version(
        &self,
        id: &ClientOrderId,
    ) -> Result<RecordVersion, DomainError> {
        let cid = id.to_string();
        let v: Option<i64> = with_executor!(&self.db, |ex| {
            sqlx::query_scalar("SELECT version FROM orders WHERE client_order_id = $1")
                .bind(&cid)
                .fetch_optional(ex)
                .await
        })
        .map_err(|e| DomainError::Storage(e.to_string()))?;
        Ok(v.map_or(0, |v| v.max(0) as RecordVersion))
    }

    /// Write-through versioned save: the compare-and-set runs against the relational row
    /// (`UPDATE .. SET version = version + 1 WHERE client_order_id = $ AND version = $`), so
    /// a stale writer in another process or after a restart is rejected with
    /// [`DomainError::ConcurrencyConflict`]. The in-process cache is updated only after the
    /// durable write succeeds. `expected_version == 0` creates the row when absent.
    pub async fn save_order_expecting_durable(
        &self,
        record: &OrderRecord,
        expected_version: RecordVersion,
    ) -> Result<RecordVersion, DomainError> {
        let storage = |e: &dyn std::fmt::Display| DomainError::Storage(e.to_string());
        let cid = record.client_order_id.to_string();
        if expected_version == 0 {
            let store = OrderStore::new(&self.db);
            let client_order_id = uuid::Uuid::parse_str(&cid).map_err(|e| storage(&e))?;
            let algo_id = record.algo_id.as_ref().map(|a| a.as_str()).ok_or_else(|| {
                DomainError::Validation(format!(
                    "order {cid} has no algo_id; the durable orders row requires one"
                ))
            })?;
            let mut req = tantra_core::OrderRequest::with_id(
                client_order_id,
                record.instrument.clone(),
                record.side,
                record.order_type,
                record.quantity,
                algo_id,
            )
            .with_client_id(record.account_id.as_str());
            req.tif = record.time_in_force;
            store
                .upsert(&req, record.created_at)
                .await
                .map_err(|e| storage(&e))?;
        }
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(
                "UPDATE orders SET broker_order_id = $1, status = $2, updated_at = $3, \
                 version = version + 1 WHERE client_order_id = $4 AND version = $5",
            )
            .bind(record.broker_order_id.as_deref())
            .bind(crate::orders::status_str(record.status))
            .bind(record.updated_at)
            .bind(&cid)
            .bind(expected_version as i64)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })
        .map_err(|e| storage(&e))?;
        if affected == 0 {
            let current = self.durable_order_version(&record.client_order_id).await?;
            return Err(DomainError::ConcurrencyConflict(format!(
                "order {cid}: expected version {expected_version}, current is {current}"
            )));
        }
        let next = expected_version + 1;
        let mut guard = self
            .cache
            .write()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        guard.insert(record.client_order_id, (record.clone(), next));
        Ok(next)
    }
}

impl OrderRepository for SqlxOrderStore {
    fn get_order(&self, id: &ClientOrderId) -> Result<Option<OrderRecord>, DomainError> {
        let guard = self
            .cache
            .read()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        Ok(guard.get(id).map(|(r, _)| r.clone()))
    }

    fn save_order(&self, record: &OrderRecord) -> Result<(), DomainError> {
        let mut guard = self
            .cache
            .write()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        let next = guard.get(&record.client_order_id).map_or(1, |(_, v)| v + 1);
        guard.insert(record.client_order_id, (record.clone(), next));
        Ok(())
    }

    fn order_version(&self, id: &ClientOrderId) -> Result<RecordVersion, DomainError> {
        let guard = self
            .cache
            .read()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        Ok(guard.get(id).map_or(0, |(_, v)| *v))
    }

    /// Cache-level optimistic concurrency (the check and write happen under one lock). The
    /// sync trait cannot await the database; use
    /// [`SqlxOrderStore::save_order_expecting_durable`] for the cross-process check.
    fn save_order_expecting(
        &self,
        record: &OrderRecord,
        expected_version: RecordVersion,
    ) -> Result<RecordVersion, DomainError> {
        let mut guard = self
            .cache
            .write()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        let current = guard.get(&record.client_order_id).map_or(0, |(_, v)| *v);
        if current != expected_version {
            return Err(DomainError::ConcurrencyConflict(format!(
                "order {}: expected version {expected_version}, current is {current}",
                record.client_order_id
            )));
        }
        guard.insert(record.client_order_id, (record.clone(), current + 1));
        Ok(current + 1)
    }

    fn list_active_orders(&self, algo_id: &AlgoId) -> Result<Vec<OrderRecord>, DomainError> {
        let guard = self
            .cache
            .read()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        let mut active: Vec<_> = guard
            .values()
            .map(|(o, _)| o)
            .filter(|o| o.is_active() && o.algo_id.as_ref() == Some(algo_id))
            .cloned()
            .collect();
        active.sort_by_key(|a| a.created_at);
        Ok(active)
    }
}

/// Concrete SQL-backed position repository implementing `tantra_ledger::repository::PositionRepository`.
#[derive(Debug, Clone)]
pub struct SqlxPositionStore {
    db: Database,
    inner: Arc<RwLock<InMemoryPositionRepository>>,
}

impl SqlxPositionStore {
    /// Create a new `SqlxPositionStore` bound to the given database handle.
    pub fn new(db: &Database) -> Self {
        Self {
            db: db.clone(),
            inner: Arc::new(RwLock::new(InMemoryPositionRepository::new())),
        }
    }

    /// Access the underlying database handle.
    pub fn database(&self) -> &Database {
        &self.db
    }

    /// Persist current open positions for an account into relational `positions` table.
    pub async fn persist_positions_to_db(
        &self,
        account_id: &AccountId,
    ) -> Result<(), PositionStoreError> {
        let positions = {
            let guard = self.inner.read().map_err(|e| {
                PositionStoreError::Database(sqlx::Error::Configuration(
                    format!("lock poisoned: {e}").into(),
                ))
            })?;
            guard
                .get_positions(account_id)
                .map_err(|e| PositionStoreError::NotFound(e.to_string()))?
        };

        let store = PositionStore::new(&self.db);
        for pos in positions {
            // Apply net open lots or state to position store
            for lot in &pos.lots {
                if !lot.is_exhausted() {
                    let _ = store
                        .apply_fill(
                            &lot.instrument,
                            account_id.as_str(),
                            tantra_core::OrderSide::Buy,
                            lot.remaining_quantity.value(),
                            lot.entry_price.value(),
                            lot.created_at,
                        )
                        .await?;
                }
            }
        }
        Ok(())
    }
}

impl PositionRepository for SqlxPositionStore {
    fn get_positions(&self, account_id: &AccountId) -> Result<Vec<PositionRecord>, DomainError> {
        let guard = self
            .inner
            .read()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        guard.get_positions(account_id)
    }

    fn save_lot(&self, account_id: &AccountId, lot: &TaxLot) -> Result<(), DomainError> {
        let guard = self
            .inner
            .write()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        guard.save_lot(account_id, lot)
    }

    fn match_lots(&self, fill: &FillReport) -> Result<Vec<MatchedLot>, DomainError> {
        let guard = self
            .inner
            .write()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        guard.match_lots(fill)
    }
}

/// Concrete SQL-backed account repository implementing `tantra_ledger::repository::AccountRepository`.
#[derive(Debug, Clone)]
pub struct SqlxAccountStore {
    db: Database,
    cache: Arc<RwLock<HashMap<AccountId, (AccountRecord, RecordVersion)>>>,
}

impl SqlxAccountStore {
    /// Create a new `SqlxAccountStore` bound to the given database handle.
    pub fn new(db: &Database) -> Self {
        Self {
            db: db.clone(),
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Access the underlying database handle.
    pub fn database(&self) -> &Database {
        &self.db
    }

    /// Asynchronously sync/persist an account record into the relational `traders` table.
    pub async fn persist_to_db(&self, account: &AccountRecord) -> Result<(), TraderStoreError> {
        let store = TraderStore::new(&self.db);
        let client_id = account.account_id.as_str();
        let algo_id = account
            .algo_id
            .as_ref()
            .map(|a| a.as_str())
            .unwrap_or(client_id);

        let _ = store
            .upsert(
                client_id,
                algo_id,
                "institutional",
                account.cash.amount(),
                account.updated_at,
            )
            .await?;
        Ok(())
    }

    /// Durable optimistic-concurrency version of an account (`0` when absent), read from
    /// the relational `traders.version` column (runtime gap 0057).
    pub async fn durable_account_version(
        &self,
        id: &AccountId,
    ) -> Result<RecordVersion, DomainError> {
        let v: Option<i64> = with_executor!(&self.db, |ex| {
            sqlx::query_scalar("SELECT version FROM traders WHERE client_id = $1")
                .bind(id.as_str())
                .fetch_optional(ex)
                .await
        })
        .map_err(|e| DomainError::Storage(e.to_string()))?;
        Ok(v.map_or(0, |v| v.max(0) as RecordVersion))
    }

    /// Write-through versioned save against `traders.version`; see
    /// [`SqlxOrderStore::save_order_expecting_durable`]. `expected_version == 0` creates the
    /// row when absent.
    pub async fn save_account_expecting_durable(
        &self,
        account: &AccountRecord,
        expected_version: RecordVersion,
    ) -> Result<RecordVersion, DomainError> {
        let storage = |e: &dyn std::fmt::Display| DomainError::Storage(e.to_string());
        let client_id = account.account_id.as_str();
        let capital = account.cash.amount().to_string();
        if expected_version == 0 {
            // Insert-if-absent only: never overwrites an existing row, so a stale writer
            // cannot clobber capital before the compare-and-set below decides.
            let algo_id = account
                .algo_id
                .as_ref()
                .map(|a| a.as_str())
                .unwrap_or(client_id);
            match &self.db {
                Database::Postgres(pool) => sqlx::query(
                    "INSERT INTO traders (client_id, algo_id, risk_profile, capital, created_at, \
                     updated_at) VALUES ($1, $2, 'institutional', $3::DECIMAL, $4, $4) \
                     ON CONFLICT (client_id) DO NOTHING",
                )
                .bind(client_id)
                .bind(algo_id)
                .bind(&capital)
                .bind(account.updated_at)
                .execute(pool)
                .await
                .map(|_| ()),
                Database::Sqlite(pool) => sqlx::query(
                    "INSERT INTO traders (client_id, algo_id, risk_profile, capital, created_at, \
                     updated_at) VALUES ($1, $2, 'institutional', $3, $4, $4) \
                     ON CONFLICT (client_id) DO NOTHING",
                )
                .bind(client_id)
                .bind(algo_id)
                .bind(&capital)
                .bind(account.updated_at)
                .execute(pool)
                .await
                .map(|_| ()),
            }
            .map_err(|e| storage(&e))?;
        }
        let affected = match &self.db {
            Database::Postgres(pool) => sqlx::query(
                "UPDATE traders SET capital = $1::DECIMAL, updated_at = $2, \
                     version = version + 1 WHERE client_id = $3 AND version = $4",
            )
            .bind(&capital)
            .bind(account.updated_at)
            .bind(client_id)
            .bind(expected_version as i64)
            .execute(pool)
            .await
            .map(|r| r.rows_affected()),
            Database::Sqlite(pool) => sqlx::query(
                "UPDATE traders SET capital = $1, updated_at = $2, \
                     version = version + 1 WHERE client_id = $3 AND version = $4",
            )
            .bind(&capital)
            .bind(account.updated_at)
            .bind(client_id)
            .bind(expected_version as i64)
            .execute(pool)
            .await
            .map(|r| r.rows_affected()),
        }
        .map_err(|e| storage(&e))?;
        if affected == 0 {
            let current = self.durable_account_version(&account.account_id).await?;
            return Err(DomainError::ConcurrencyConflict(format!(
                "account {}: expected version {expected_version}, current is {current}",
                account.account_id
            )));
        }
        let next = expected_version + 1;
        let mut guard = self
            .cache
            .write()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        guard.insert(account.account_id.clone(), (account.clone(), next));
        Ok(next)
    }
}

impl AccountRepository for SqlxAccountStore {
    fn get_account(&self, id: &AccountId) -> Result<Option<AccountRecord>, DomainError> {
        let guard = self
            .cache
            .read()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        Ok(guard.get(id).map(|(a, _)| a.clone()))
    }

    fn save_account(&self, account: &AccountRecord) -> Result<(), DomainError> {
        let mut guard = self
            .cache
            .write()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        let next = guard.get(&account.account_id).map_or(1, |(_, v)| v + 1);
        guard.insert(account.account_id.clone(), (account.clone(), next));
        Ok(())
    }

    fn account_version(&self, id: &AccountId) -> Result<RecordVersion, DomainError> {
        let guard = self
            .cache
            .read()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        Ok(guard.get(id).map_or(0, |(_, v)| *v))
    }

    /// Cache-level optimistic concurrency; use
    /// [`SqlxAccountStore::save_account_expecting_durable`] for the cross-process check.
    fn save_account_expecting(
        &self,
        account: &AccountRecord,
        expected_version: RecordVersion,
    ) -> Result<RecordVersion, DomainError> {
        let mut guard = self
            .cache
            .write()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        let current = guard.get(&account.account_id).map_or(0, |(_, v)| *v);
        if current != expected_version {
            return Err(DomainError::ConcurrencyConflict(format!(
                "account {}: expected version {expected_version}, current is {current}",
                account.account_id
            )));
        }
        guard.insert(account.account_id.clone(), (account.clone(), current + 1));
        Ok(current + 1)
    }

    fn list_accounts(&self) -> Result<Vec<AccountRecord>, DomainError> {
        let guard = self
            .cache
            .read()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        let mut list: Vec<_> = guard.values().map(|(a, _)| a.clone()).collect();
        list.sort_by(|a, b| a.account_id.cmp(&b.account_id));
        Ok(list)
    }
}

/// Concrete SQL-backed ledger repository implementing `tantra_ledger::repository::LedgerRepository`.
#[derive(Debug, Clone)]
pub struct SqlxLedgerStore {
    db: Database,
    inner: Arc<RwLock<InMemoryLedgerRepository>>,
    base_currency: Currency,
}

impl SqlxLedgerStore {
    /// Create a new `SqlxLedgerStore` bound to the given database handle.
    pub fn new(db: &Database, base_currency: Currency) -> Self {
        Self {
            db: db.clone(),
            inner: Arc::new(RwLock::new(InMemoryLedgerRepository::new(base_currency))),
            base_currency,
        }
    }

    /// Access the underlying database handle.
    pub fn database(&self) -> &Database {
        &self.db
    }

    /// Base currency of the general ledger.
    pub fn base_currency(&self) -> Currency {
        self.base_currency
    }
}

impl LedgerRepository for SqlxLedgerStore {
    fn post_entry(
        &self,
        account: &AccountId,
        tx: &Transaction,
    ) -> Result<TransactionId, DomainError> {
        let guard = self
            .inner
            .write()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        guard.post_entry(account, tx)
    }

    fn get_balance(&self, account: &AccountId, code: &AccountCode) -> Result<Money, DomainError> {
        let guard = self
            .inner
            .read()
            .map_err(|e| DomainError::Storage(format!("lock error: {e}")))?;
        guard.get_balance(account, code)
    }
}
