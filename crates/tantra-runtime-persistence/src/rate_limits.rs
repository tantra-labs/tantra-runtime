//! Shared DB-backed token-bucket rate limiter store (Plan 0028 Phase D3).
//!
//! Persists `(window_start_ms, tokens_remaining)` per `(broker, account_id, rate_class)`
//! in `shared_rate_limits` using exact [`rust_decimal::Decimal`] arithmetic and
//! parameterized SQL so multiple process handles share one broker rate budget.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use tantra_core::Clock;
use tantra_exec_core::{BrokerError, RateLimitKey, RateLimitStore, RateLimiterConfig};
use tokio::sync::RwLock;

use crate::{Database, with_executor};

/// Persistent [`RateLimitStore`] backed by `shared_rate_limits` in [`Database`].
pub struct SqlxRateLimitStore {
    db: Database,
    clock: Arc<dyn Clock>,
    overrides: RwLock<BTreeMap<RateLimitKey, (Decimal, Decimal)>>,
}

impl std::fmt::Debug for SqlxRateLimitStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlxRateLimitStore")
            .field("is_sqlite", &self.db.is_sqlite())
            .finish()
    }
}

impl SqlxRateLimitStore {
    /// Construct a new [`SqlxRateLimitStore`] over `db` using `clock`.
    pub fn new(db: &Database, clock: Arc<dyn Clock>) -> Self {
        Self {
            db: db.clone(),
            clock,
            overrides: RwLock::new(BTreeMap::new()),
        }
    }

    async fn effective_limits(
        &self,
        key: &RateLimitKey,
        config: &RateLimiterConfig,
    ) -> Result<(Decimal, Decimal, Decimal), BrokerError> {
        let validated = config.clone().validated()?;
        let guard = self.overrides.read().await;
        if let Some((cap, rate)) = guard.get(key) {
            Ok((*cap, *rate, validated.initial_tokens.min(*cap)))
        } else {
            Ok((
                validated.capacity_tokens,
                validated.refill_rate_per_sec,
                validated.initial_tokens,
            ))
        }
    }
}

fn db_err(err: sqlx::Error) -> BrokerError {
    BrokerError::Transport(format!("rate limit database error: {err}"))
}

fn parse_decimal(raw: &str) -> Result<Decimal, BrokerError> {
    Decimal::from_str(raw)
        .map_err(|e| BrokerError::Transport(format!("invalid stored token balance '{raw}': {e}")))
}

fn refill_tokens(
    stored_tokens: Decimal,
    window_start_ms: i64,
    now_ms: i64,
    capacity: Decimal,
    refill_rate_per_sec: Decimal,
) -> Decimal {
    let elapsed_ms = (now_ms - window_start_ms).max(0);
    let elapsed_secs = Decimal::from(elapsed_ms) / Decimal::from(1000);
    (stored_tokens + elapsed_secs * refill_rate_per_sec).min(capacity)
}

#[async_trait]
impl RateLimitStore for SqlxRateLimitStore {
    async fn try_acquire(
        &self,
        key: &RateLimitKey,
        config: &RateLimiterConfig,
        cost: Decimal,
    ) -> Result<bool, BrokerError> {
        if cost < Decimal::ZERO {
            return Err(BrokerError::InvalidRequest(
                "rate limit cost must be non-negative".into(),
            ));
        }
        let (capacity, refill_rate, initial_tokens) = self.effective_limits(key, config).await?;
        let now_ms = self.clock.now().timestamp_millis();
        let initial_str = initial_tokens.to_string();
        let rate_class = key.class.as_str();

        with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await.map_err(db_err)?;

            // Seed the row if absent; on SQLite this also acquires the write lock
            // before the SELECT below, preventing read-to-write upgrade SQLITE_BUSY.
            sqlx::query(
                "INSERT INTO shared_rate_limits
                 (broker, account_id, rate_class, window_start_ms, tokens_remaining)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (broker, account_id, rate_class) DO NOTHING",
            )
            .bind(&key.broker)
            .bind(&key.account_id)
            .bind(rate_class)
            .bind(now_ms)
            .bind(&initial_str)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            let select_sql = if self.db.is_sqlite() {
                "SELECT window_start_ms, tokens_remaining FROM shared_rate_limits
                 WHERE broker = $1 AND account_id = $2 AND rate_class = $3"
            } else {
                "SELECT window_start_ms, tokens_remaining FROM shared_rate_limits
                 WHERE broker = $1 AND account_id = $2 AND rate_class = $3
                 FOR UPDATE"
            };

            let (window_start_ms, tokens_str): (i64, String) = sqlx::query_as(select_sql)
                .bind(&key.broker)
                .bind(&key.account_id)
                .bind(rate_class)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;

            let stored_tokens = parse_decimal(&tokens_str)?;
            let refilled = refill_tokens(
                stored_tokens,
                window_start_ms,
                now_ms,
                capacity,
                refill_rate,
            );

            if refilled >= cost {
                let remaining = (refilled - cost).to_string();
                sqlx::query(
                    "UPDATE shared_rate_limits
                     SET window_start_ms = $1, tokens_remaining = $2
                     WHERE broker = $3 AND account_id = $4 AND rate_class = $5",
                )
                .bind(now_ms)
                .bind(&remaining)
                .bind(&key.broker)
                .bind(&key.account_id)
                .bind(rate_class)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                tx.commit().await.map_err(db_err)?;
                Ok(true)
            } else {
                tx.commit().await.map_err(db_err)?;
                Ok(false)
            }
        })
    }

    async fn available_tokens(
        &self,
        key: &RateLimitKey,
        config: &RateLimiterConfig,
    ) -> Result<Decimal, BrokerError> {
        let (capacity, refill_rate, initial_tokens) = self.effective_limits(key, config).await?;
        let now_ms = self.clock.now().timestamp_millis();
        let rate_class = key.class.as_str();

        let row: Option<(i64, String)> = with_executor!(&self.db, |ex| {
            sqlx::query_as(
                "SELECT window_start_ms, tokens_remaining FROM shared_rate_limits
                 WHERE broker = $1 AND account_id = $2 AND rate_class = $3",
            )
            .bind(&key.broker)
            .bind(&key.account_id)
            .bind(rate_class)
            .fetch_optional(ex)
            .await
        })
        .map_err(db_err)?;

        match row {
            Some((window_start_ms, tokens_str)) => {
                let stored = parse_decimal(&tokens_str)?;
                Ok(refill_tokens(
                    stored,
                    window_start_ms,
                    now_ms,
                    capacity,
                    refill_rate,
                ))
            }
            None => Ok(initial_tokens),
        }
    }

    async fn set_limits(
        &self,
        key: &RateLimitKey,
        capacity_tokens: Decimal,
        refill_rate_per_sec: Decimal,
    ) -> Result<(), BrokerError> {
        if capacity_tokens <= Decimal::ZERO {
            return Err(BrokerError::InvalidRequest(
                "rate limiter capacity must be positive".into(),
            ));
        }
        if refill_rate_per_sec < Decimal::ZERO {
            return Err(BrokerError::InvalidRequest(
                "rate limiter refill rate must be non-negative".into(),
            ));
        }
        self.overrides
            .write()
            .await
            .insert(key.clone(), (capacity_tokens, refill_rate_per_sec));
        Ok(())
    }
}
