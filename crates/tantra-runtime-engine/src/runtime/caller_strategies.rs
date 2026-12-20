//! Per-caller strategy catalogs (gap 0018): `POST /strategies` compiles into the caller's own
//! catalog and a run resolves a compiled strategy id only from its submitter's catalog, so one
//! token can neither list nor run another token's compiled strategies.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use tantra_runtime_api::{CompiledStrategy, StrategyCatalog};

/// One [`StrategyCatalog`] per caller, all with the same capacity.
pub struct CallerStrategies {
    limit: usize,
    by_caller: Mutex<HashMap<String, StrategyCatalog>>,
}

impl Default for CallerStrategies {
    fn default() -> Self {
        Self::with_limit(StrategyCatalog::default().limit())
    }
}

impl CallerStrategies {
    /// Empty catalogs that each hold at most `limit` strategies.
    pub fn with_limit(limit: usize) -> Self {
        Self {
            limit,
            by_caller: Mutex::new(HashMap::new()),
        }
    }

    /// Seeds `caller`'s catalog (tests and embedders that pre-load strategies).
    pub fn seeded(caller: &str, catalog: StrategyCatalog) -> Self {
        let this = Self::with_limit(catalog.limit());
        this.lock().insert(caller.to_owned(), catalog);
        this
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, StrategyCatalog>> {
        self.by_caller
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `f` on `caller`'s catalog (created empty on first use).
    pub fn with<R>(&self, caller: &str, f: impl FnOnce(&mut StrategyCatalog) -> R) -> R {
        let mut map = self.lock();
        let catalog = map
            .entry(caller.to_owned())
            .or_insert_with(|| StrategyCatalog::with_limit(self.limit));
        f(catalog)
    }

    /// The strategy `id` in `caller`'s catalog, if any. Another caller's id is `None`.
    pub fn get(&self, caller: &str, id: &str) -> Option<CompiledStrategy> {
        self.lock().get(caller).and_then(|c| c.get(id)).cloned()
    }
}
