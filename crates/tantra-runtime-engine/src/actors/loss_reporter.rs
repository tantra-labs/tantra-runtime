//! Reports each fill's realized profit or loss to the shared pre-trade risk gate and
//! rebuilds today's losses after a restart.
//!
//! One reporter is shared by every live account, because two accounts may run the same
//! algo and the gate counts losses per algo. The reporter remembers, per account, the
//! losses it has seen today (IST), so a rebuild of one account can never lower what
//! another account already recorded.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use tantra_core::{Currency, Money};
use tantra_risk::{RiskEngine, SharedRiskEngine};
use tracing::error;

use crate::actors::account_router::LiveClock;

/// Losses one account has seen on one IST day, per algo.
#[derive(Default)]
struct AccountLosses {
    day: Option<NaiveDate>,
    by_algo: BTreeMap<String, Decimal>,
}

struct Inner {
    risk: SharedRiskEngine,
    clock: LiveClock,
    // Lock order is always this mutex first, then the gate. Never held across an await.
    accounts: Mutex<BTreeMap<String, AccountLosses>>,
}

/// Feeds realized results into the risk gate. Cheap to clone; clones share state.
#[derive(Clone)]
pub struct LossReporter {
    inner: Arc<Inner>,
}

impl LossReporter {
    /// Create a reporter for the given gate; `clock` supplies the current time.
    pub fn new(risk: SharedRiskEngine, clock: LiveClock) -> Self {
        Self {
            inner: Arc::new(Inner {
                risk,
                clock,
                accounts: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, AccountLosses>> {
        self.inner
            .accounts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The injected clock's current instant.
    pub fn now(&self) -> DateTime<Utc> {
        (self.inner.clock)()
    }

    /// Today's IST trading day by the injected clock.
    pub fn today(&self) -> NaiveDate {
        RiskEngine::trading_day((self.inner.clock)())
    }

    /// Report one fill's realized result (without fees). A zero result does nothing; a
    /// result that is not in rupees is logged and not recorded.
    pub fn record_fill(&self, account: &str, algo: &str, realized: Money) {
        let amount = realized.amount();
        if amount.is_zero() {
            return;
        }
        if realized.currency() != Currency::Inr {
            error!(
                account,
                algo,
                %amount,
                currency = ?realized.currency(),
                "realized result is not in INR; not reported to the risk gate"
            );
            return;
        }
        let now = (self.inner.clock)();
        let today = RiskEngine::trading_day(now);
        let mut accounts = self.lock();
        accounts.retain(|_, a| a.day == Some(today));
        self.inner.risk.with(|e| e.record_pnl(algo, amount, now));
        if amount < Decimal::ZERO {
            let entry = accounts.entry(account.to_string()).or_default();
            entry.day = Some(today);
            let held = entry.by_algo.entry(algo.to_string()).or_default();
            *held = held.saturating_add(-amount);
        }
    }

    /// An account rebuilt from its log: `losses` are its losses of today per algo. The
    /// gate is raised to the sum over all accounts; it is never lowered.
    pub fn rebuilt(&self, account: &str, losses: BTreeMap<String, Decimal>) {
        let now = (self.inner.clock)();
        let today = RiskEngine::trading_day(now);
        let mut accounts = self.lock();
        accounts.retain(|_, a| a.day == Some(today));
        let entry = accounts.entry(account.to_string()).or_default();
        entry.day = Some(today);
        for (algo, loss) in losses {
            let held = entry.by_algo.entry(algo).or_default();
            if loss > *held {
                *held = loss;
            }
        }
        let mut sums: BTreeMap<String, Decimal> = BTreeMap::new();
        for a in accounts.values() {
            for (algo, loss) in &a.by_algo {
                let sum = sums.entry(algo.clone()).or_default();
                *sum = sum.saturating_add(*loss);
            }
        }
        self.inner.risk.restore_daily_loss(&sums, now);
    }
}
