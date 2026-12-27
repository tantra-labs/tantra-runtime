//! Durable single-session lease coordinator backed by PostgreSQL or SQLite
//! (Plan 0028 Phase D2).
//!
//! Implements [`tantra_core::SessionLease`] over [`crate::Database`] with an
//! injected [`tantra_core::Clock`] and [`tokio::runtime::Handle`]. Callers must
//! invoke trait methods from a blocking context (e.g. `tokio::task::spawn_blocking`),
//! never directly on a Tokio async worker thread.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use tantra_core::{Clock, HolderId, LeaseError, LeaseGrant, PortError, SessionKey, SessionLease};

use crate::{Database, with_executor};

/// Durable [`SessionLease`] backed by `session_leases` in [`Database`].
#[derive(Clone)]
pub struct SqlxSessionLease {
    db: Database,
    clock: Arc<dyn Clock>,
    handle: tokio::runtime::Handle,
}

impl std::fmt::Debug for SqlxSessionLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlxSessionLease")
            .field("is_sqlite", &self.db.is_sqlite())
            .finish()
    }
}

impl SqlxSessionLease {
    /// Construct a new [`SqlxSessionLease`] over `db` using `clock` and `handle`.
    pub fn new(db: &Database, clock: Arc<dyn Clock>, handle: tokio::runtime::Handle) -> Self {
        Self {
            db: db.clone(),
            clock,
            handle,
        }
    }
}

fn fmt_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn parse_ts(raw: &str) -> Result<DateTime<Utc>, LeaseError> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| {
            LeaseError::Unavailable(PortError::ConnectionFailed(format!(
                "invalid stored lease timestamp '{raw}': {e}"
            )))
        })
}

fn validate_ttl(ttl: Duration) -> Result<chrono::Duration, LeaseError> {
    if ttl.is_zero() {
        return Err(LeaseError::InvalidInput("ttl must be positive".into()));
    }
    chrono::Duration::from_std(ttl)
        .map_err(|e| LeaseError::InvalidInput(format!("ttl out of range: {e}")))
}

fn db_unavailable(err: sqlx::Error) -> LeaseError {
    LeaseError::Unavailable(PortError::ConnectionFailed(format!(
        "session lease database error: {err}"
    )))
}

impl SessionLease for SqlxSessionLease {
    fn acquire(
        &self,
        key: &SessionKey,
        holder: &HolderId,
        ttl: Duration,
    ) -> Result<LeaseGrant, LeaseError> {
        let chrono_ttl = validate_ttl(ttl)?;
        let now = self.clock.now();
        let expires_at = now + chrono_ttl;
        let now_str = fmt_ts(now);
        let expires_str = fmt_ts(expires_at);

        self.handle.block_on(async {
            let granted: Option<(i64, String)> = with_executor!(&self.db, |ex| {
                sqlx::query_as::<_, (i64, String)>(
                    "INSERT INTO session_leases (broker, api_key_id, holder, epoch, expires_at)
                     VALUES ($1, $2, $3, 1, $4)
                     ON CONFLICT (broker, api_key_id) DO UPDATE
                     SET holder = excluded.holder,
                         epoch = session_leases.epoch + 1,
                         expires_at = excluded.expires_at
                     WHERE session_leases.expires_at <= $5
                        OR session_leases.holder = excluded.holder
                     RETURNING epoch, expires_at",
                )
                .bind(&key.broker)
                .bind(&key.api_key_id)
                .bind(holder.as_str())
                .bind(&expires_str)
                .bind(&now_str)
                .fetch_optional(ex)
                .await
            })
            .map_err(db_unavailable)?;

            if let Some((epoch, exp_str)) = granted {
                let epoch = u64::try_from(epoch).map_err(|_| {
                    LeaseError::Unavailable(PortError::ConnectionFailed(format!(
                        "negative lease epoch {epoch}"
                    )))
                })?;
                let expires_at = parse_ts(&exp_str)?;
                return Ok(LeaseGrant { epoch, expires_at });
            }

            let existing: Option<(String, String)> = with_executor!(&self.db, |ex| {
                sqlx::query_as::<_, (String, String)>(
                    "SELECT holder, expires_at FROM session_leases
                     WHERE broker = $1 AND api_key_id = $2",
                )
                .bind(&key.broker)
                .bind(&key.api_key_id)
                .fetch_optional(ex)
                .await
            })
            .map_err(db_unavailable)?;

            match existing {
                Some((other_holder, other_exp)) => {
                    let holder = HolderId::try_new(other_holder)?;
                    let until = parse_ts(&other_exp)?;
                    Err(LeaseError::HeldByOther { holder, until })
                }
                None => Err(LeaseError::Unavailable(PortError::ConnectionFailed(
                    "lease row absent after conflict".into(),
                ))),
            }
        })
    }

    fn renew(
        &self,
        key: &SessionKey,
        grant: &LeaseGrant,
        ttl: Duration,
    ) -> Result<LeaseGrant, LeaseError> {
        let chrono_ttl = validate_ttl(ttl)?;
        let now = self.clock.now();
        if grant.is_expired_at(now) {
            return Err(LeaseError::Expired);
        }
        let expires_at = now + chrono_ttl;
        let now_str = fmt_ts(now);
        let expires_str = fmt_ts(expires_at);
        let epoch_i64 = i64::try_from(grant.epoch)
            .map_err(|_| LeaseError::InvalidInput("lease epoch exceeds i64".into()))?;

        self.handle.block_on(async {
            let renewed: Option<(i64, String)> = with_executor!(&self.db, |ex| {
                sqlx::query_as::<_, (i64, String)>(
                    "UPDATE session_leases
                     SET expires_at = $1
                     WHERE broker = $2 AND api_key_id = $3 AND epoch = $4 AND expires_at > $5
                     RETURNING epoch, expires_at",
                )
                .bind(&expires_str)
                .bind(&key.broker)
                .bind(&key.api_key_id)
                .bind(epoch_i64)
                .bind(&now_str)
                .fetch_optional(ex)
                .await
            })
            .map_err(db_unavailable)?;

            match renewed {
                Some((epoch, exp_str)) => {
                    let epoch = u64::try_from(epoch).map_err(|_| {
                        LeaseError::Unavailable(PortError::ConnectionFailed(format!(
                            "negative lease epoch {epoch}"
                        )))
                    })?;
                    let expires_at = parse_ts(&exp_str)?;
                    Ok(LeaseGrant { epoch, expires_at })
                }
                None => Err(LeaseError::Expired),
            }
        })
    }

    fn release(&self, key: &SessionKey, grant: &LeaseGrant) -> Result<(), LeaseError> {
        let now_str = fmt_ts(self.clock.now());
        let epoch_i64 = i64::try_from(grant.epoch)
            .map_err(|_| LeaseError::InvalidInput("lease epoch exceeds i64".into()))?;

        // Keep the row with its fencing epoch intact and expire it immediately so
        // the next acquire increments epoch monotonically above `grant.epoch`.
        self.handle.block_on(async {
            with_executor!(&self.db, |ex| {
                sqlx::query(
                    "UPDATE session_leases
                     SET expires_at = $1
                     WHERE broker = $2 AND api_key_id = $3 AND epoch = $4",
                )
                .bind(&now_str)
                .bind(&key.broker)
                .bind(&key.api_key_id)
                .bind(epoch_i64)
                .execute(ex)
                .await
                .map(|_| ())
            })
            .map_err(db_unavailable)?;
            Ok(())
        })
    }
}
