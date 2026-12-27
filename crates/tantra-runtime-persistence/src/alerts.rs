//! SQLx persistence for group-level alert rules, diff state snapshots, alert events,
//! digest queues, and notification preferences (`tantra-runtime` plan 0007 / Step 35).

use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{QueryBuilder, Row};
use thiserror::Error;

use crate::{Database, with_executor};

/// Default maximum number of events returned by [`AlertStore::list_events`] when `limit == 0`.
pub const DEFAULT_EVENT_LIST_LIMIT: u32 = 100;

/// Hard cap on events returned by [`AlertStore::list_events`].
pub const MAX_EVENT_LIST_LIMIT: u32 = 500;

/// Errors returned by [`AlertStore`].
#[derive(Debug, Error)]
pub enum AlertStoreError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// JSON serialization/deserialization failure.
    #[error("json error: {0}")]
    Serde(#[from] serde_json::Error),
    /// Referenced alert rule was not found.
    #[error("alert rule not found: {0}")]
    NotFound(String),
    /// Invalid input parameter.
    #[error("invalid input: {0}")]
    InvalidInput(String),
}

/// Persisted group alert rule record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredAlertRule {
    /// Unique rule identifier.
    pub id: String,
    /// Owning caller/user identifier.
    pub owner: String,
    /// Optional workspace scope.
    pub workspace_id: Option<String>,
    /// Human-readable rule name.
    pub name: String,
    /// JSON-serialized `Vec<UniverseTarget>`.
    pub universes_json: String,
    /// JSON-serialized `AlertCondition`.
    pub condition_json: String,
    /// Evaluation frequency label (`m15`, `m30`, `h1`, `daily`).
    pub frequency: String,
    /// JSON-serialized `DeliveryPolicy`.
    pub delivery_json: String,
    /// Whether the rule is currently enabled.
    pub enabled: bool,
    /// Optional snooze expiry timestamp (UTC).
    pub snoozed_until: Option<DateTime<Utc>>,
    /// Creation timestamp (UTC).
    pub created_at: DateTime<Utc>,
    /// Last update timestamp (UTC).
    pub updated_at: DateTime<Utc>,
}

/// Partial update patch for [`AlertStore::update_rule`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateAlertRulePatch {
    /// Updated rule name.
    pub name: Option<String>,
    /// Updated workspace scope (`Some(Some(id))` sets, `Some(None)` clears).
    pub workspace_id: Option<Option<String>>,
    /// Updated JSON-serialized `Vec<UniverseTarget>`.
    pub universes_json: Option<String>,
    /// Updated JSON-serialized `AlertCondition`.
    pub condition_json: Option<String>,
    /// Updated frequency label.
    pub frequency: Option<String>,
    /// Updated JSON-serialized `DeliveryPolicy`.
    pub delivery_json: Option<String>,
    /// Updated enabled flag.
    pub enabled: Option<bool>,
    /// Updated snooze expiry (`Some(Some(ts))` sets, `Some(None)` clears).
    pub snoozed_until: Option<Option<DateTime<Utc>>>,
    /// Explicit update timestamp (UTC).
    pub updated_at: DateTime<Utc>,
}

/// Persisted alert event record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredAlertEvent {
    /// Unique event identifier.
    pub id: String,
    /// Rule identifier that produced this event.
    pub rule_id: String,
    /// Owning caller/user identifier.
    pub owner: String,
    /// Optional workspace scope.
    pub workspace_id: Option<String>,
    /// Canonical instrument identifier (`EXCHANGE:SYMBOL`).
    pub instrument: String,
    /// Universe labels that matched the instrument.
    pub matched_universes: Vec<String>,
    /// Trigger kind label.
    pub trigger_kind: String,
    /// Human-readable alert summary.
    pub summary: String,
    /// Exact numeric metrics captured at observation time.
    pub metrics: BTreeMap<String, Decimal>,
    /// Observation timestamp (UTC).
    pub observed_at: DateTime<Utc>,
    /// Delivery timestamp (UTC), if dispatched.
    pub delivered_at: Option<DateTime<Utc>>,
}

/// Persisted per-owner digest notification preferences.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredDigestPrefs {
    /// Owning caller/user identifier.
    pub owner: String,
    /// Default digest mode (`live`, `hourly_digest`, `daily_digest`, `eod_summary`).
    pub mode: String,
    /// JSON-serialized `Vec<NotificationChannel>`.
    pub channels_json: String,
    /// Optional quiet-hours start in IST (`HH:MM`).
    pub quiet_start_ist: Option<String>,
    /// Optional quiet-hours end in IST (`HH:MM`).
    pub quiet_end_ist: Option<String>,
    /// Last update timestamp (UTC).
    pub updated_at: DateTime<Utc>,
}

/// Pending digest queue item joined with its underlying [`StoredAlertEvent`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredDigestQueueEntry {
    /// Queue item identifier.
    pub id: String,
    /// Owning caller/user identifier.
    pub owner: String,
    /// Enqueued alert event identifier.
    pub event_id: String,
    /// Target digest delivery mode.
    pub delivery_mode: String,
    /// Enqueue timestamp (UTC).
    pub enqueued_at: DateTime<Utc>,
    /// Dispatch timestamp (UTC), if sent.
    pub sent_at: Option<DateTime<Utc>>,
    /// Underlying alert event.
    pub event: StoredAlertEvent,
}

/// Repository port for group alerts, diff state, events, and digest preferences.
#[async_trait]
pub trait AlertStore: Send + Sync {
    /// Insert a new alert rule.
    async fn create_rule(&self, rule: &StoredAlertRule)
    -> Result<StoredAlertRule, AlertStoreError>;

    /// List alert rules for `owner`, optionally filtered by `workspace_id` and `enabled`.
    async fn list_rules(
        &self,
        owner: &str,
        workspace_id: Option<&str>,
        enabled: Option<bool>,
    ) -> Result<Vec<StoredAlertRule>, AlertStoreError>;

    /// Fetch a single alert rule scoped to `owner`.
    async fn get_rule(
        &self,
        owner: &str,
        id: &str,
    ) -> Result<Option<StoredAlertRule>, AlertStoreError>;

    /// Partially update an alert rule scoped to `owner`. Returns `None` if not found.
    async fn update_rule(
        &self,
        owner: &str,
        id: &str,
        patch: &UpdateAlertRulePatch,
    ) -> Result<Option<StoredAlertRule>, AlertStoreError>;

    /// Delete an alert rule scoped to `owner`. Returns `true` if a row was deleted.
    async fn delete_rule(&self, owner: &str, id: &str) -> Result<bool, AlertStoreError>;

    /// Set or clear `snoozed_until` on an alert rule scoped to `owner`.
    async fn snooze_rule(
        &self,
        owner: &str,
        id: &str,
        until: Option<DateTime<Utc>>,
        updated_at: DateTime<Utc>,
    ) -> Result<Option<StoredAlertRule>, AlertStoreError>;

    /// Load the last matched instrument set for `rule_id` (empty if no snapshot exists).
    async fn load_rule_state(&self, rule_id: &str) -> Result<Vec<String>, AlertStoreError>;

    /// Upsert the matched instrument snapshot for `rule_id`.
    async fn save_rule_state(
        &self,
        rule_id: &str,
        matched_instruments: &[String],
        updated_at: DateTime<Utc>,
    ) -> Result<(), AlertStoreError>;

    /// Record a fired alert event.
    async fn record_event(&self, event: &StoredAlertEvent) -> Result<(), AlertStoreError>;

    /// List alert events for `owner`, newest first, optionally filtered by `rule_id` and `workspace_id`.
    async fn list_events(
        &self,
        owner: &str,
        rule_id: Option<&str>,
        workspace_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<StoredAlertEvent>, AlertStoreError>;

    /// Load digest notification preferences for `owner`.
    async fn get_digest_prefs(
        &self,
        owner: &str,
    ) -> Result<Option<StoredDigestPrefs>, AlertStoreError>;

    /// Upsert digest notification preferences for `owner`.
    async fn save_digest_prefs(
        &self,
        owner: &str,
        prefs: &StoredDigestPrefs,
    ) -> Result<(), AlertStoreError>;

    /// Enqueue an event into the digest queue for `owner`.
    async fn enqueue_digest(
        &self,
        id: &str,
        owner: &str,
        event_id: &str,
        delivery_mode: &str,
        enqueued_at: DateTime<Utc>,
    ) -> Result<(), AlertStoreError>;

    /// List unsent (`sent_at IS NULL`) digest queue entries for `owner`, oldest first.
    async fn list_pending_digests(
        &self,
        owner: &str,
    ) -> Result<Vec<StoredDigestQueueEntry>, AlertStoreError>;
}

const RULE_COLUMNS: &str = "id, owner_id, workspace_id, name, universes_json, condition_json, \
     frequency, delivery_json, enabled, snoozed_until, created_at, updated_at";

fn rule_from_row<R>(row: &R) -> Result<StoredAlertRule, AlertStoreError>
where
    R: Row,
    for<'a> &'a str: sqlx::ColumnIndex<R>,
    String: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<String>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    bool: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    DateTime<Utc>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<DateTime<Utc>>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
{
    Ok(StoredAlertRule {
        id: row.try_get("id")?,
        owner: row.try_get("owner_id")?,
        workspace_id: row.try_get("workspace_id")?,
        name: row.try_get("name")?,
        universes_json: row.try_get("universes_json")?,
        condition_json: row.try_get("condition_json")?,
        frequency: row.try_get("frequency")?,
        delivery_json: row.try_get("delivery_json")?,
        enabled: row.try_get("enabled")?,
        snoozed_until: row.try_get("snoozed_until")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn event_from_row<R>(row: &R) -> Result<StoredAlertEvent, AlertStoreError>
where
    R: Row,
    for<'a> &'a str: sqlx::ColumnIndex<R>,
    String: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<String>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    DateTime<Utc>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<DateTime<Utc>>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
{
    let matched_universes_json: String = row.try_get("matched_universes_json")?;
    let metrics_json: String = row.try_get("metrics_json")?;
    let matched_universes: Vec<String> = serde_json::from_str(&matched_universes_json)?;
    let metrics: BTreeMap<String, Decimal> = serde_json::from_str(&metrics_json)?;

    Ok(StoredAlertEvent {
        id: row.try_get("id")?,
        rule_id: row.try_get("rule_id")?,
        owner: row.try_get("owner_id")?,
        workspace_id: row.try_get("workspace_id")?,
        instrument: row.try_get("instrument")?,
        matched_universes,
        trigger_kind: row.try_get("trigger_kind")?,
        summary: row.try_get("summary")?,
        metrics,
        observed_at: row.try_get("observed_at")?,
        delivered_at: row.try_get("delivered_at")?,
    })
}

/// SQLx implementation of [`AlertStore`] over [`Database`] (PostgreSQL & SQLite).
#[derive(Debug, Clone)]
pub struct SqlxAlertStore {
    db: Database,
}

impl SqlxAlertStore {
    /// Bind to a database handle.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }
}

#[async_trait]
impl AlertStore for SqlxAlertStore {
    async fn create_rule(
        &self,
        rule: &StoredAlertRule,
    ) -> Result<StoredAlertRule, AlertStoreError> {
        let sql = "INSERT INTO alert_rules (
                id, owner_id, workspace_id, name, universes_json, condition_json,
                frequency, delivery_json, enabled, snoozed_until, created_at, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)";

        with_executor!(&self.db, |ex| {
            sqlx::query(sql)
                .bind(&rule.id)
                .bind(&rule.owner)
                .bind(&rule.workspace_id)
                .bind(&rule.name)
                .bind(&rule.universes_json)
                .bind(&rule.condition_json)
                .bind(&rule.frequency)
                .bind(&rule.delivery_json)
                .bind(rule.enabled)
                .bind(rule.snoozed_until)
                .bind(rule.created_at)
                .bind(rule.updated_at)
                .execute(ex)
                .await?;
        });

        Ok(rule.clone())
    }

    async fn list_rules(
        &self,
        owner: &str,
        workspace_id: Option<&str>,
        enabled: Option<bool>,
    ) -> Result<Vec<StoredAlertRule>, AlertStoreError> {
        with_executor!(&self.db, |ex| {
            let mut qb = QueryBuilder::new(format!(
                "SELECT {RULE_COLUMNS} FROM alert_rules WHERE owner_id = "
            ));
            qb.push_bind(owner);
            if let Some(ws) = workspace_id {
                qb.push(" AND workspace_id = ");
                qb.push_bind(ws);
            }
            if let Some(flag) = enabled {
                qb.push(" AND enabled = ");
                qb.push_bind(flag);
            }
            qb.push(" ORDER BY created_at ASC, id ASC");
            let rows = qb.build().fetch_all(ex).await?;
            rows.iter().map(rule_from_row).collect()
        })
    }

    async fn get_rule(
        &self,
        owner: &str,
        id: &str,
    ) -> Result<Option<StoredAlertRule>, AlertStoreError> {
        let sql = format!("SELECT {RULE_COLUMNS} FROM alert_rules WHERE owner_id = $1 AND id = $2");
        with_executor!(&self.db, |ex| {
            let row = sqlx::query(&sql)
                .bind(owner)
                .bind(id)
                .fetch_optional(ex)
                .await?;
            row.as_ref().map(rule_from_row).transpose()
        })
    }

    async fn update_rule(
        &self,
        owner: &str,
        id: &str,
        patch: &UpdateAlertRulePatch,
    ) -> Result<Option<StoredAlertRule>, AlertStoreError> {
        let Some(existing) = self.get_rule(owner, id).await? else {
            return Ok(None);
        };

        let updated = StoredAlertRule {
            id: existing.id,
            owner: existing.owner,
            workspace_id: match &patch.workspace_id {
                Some(ws) => ws.clone(),
                None => existing.workspace_id,
            },
            name: patch.name.clone().unwrap_or(existing.name),
            universes_json: patch
                .universes_json
                .clone()
                .unwrap_or(existing.universes_json),
            condition_json: patch
                .condition_json
                .clone()
                .unwrap_or(existing.condition_json),
            frequency: patch.frequency.clone().unwrap_or(existing.frequency),
            delivery_json: patch
                .delivery_json
                .clone()
                .unwrap_or(existing.delivery_json),
            enabled: patch.enabled.unwrap_or(existing.enabled),
            snoozed_until: match patch.snoozed_until {
                Some(ts) => ts,
                None => existing.snoozed_until,
            },
            created_at: existing.created_at,
            updated_at: patch.updated_at,
        };

        let sql = "UPDATE alert_rules
            SET workspace_id = $1,
                name = $2,
                universes_json = $3,
                condition_json = $4,
                frequency = $5,
                delivery_json = $6,
                enabled = $7,
                snoozed_until = $8,
                updated_at = $9
            WHERE owner_id = $10 AND id = $11";

        with_executor!(&self.db, |ex| {
            sqlx::query(sql)
                .bind(&updated.workspace_id)
                .bind(&updated.name)
                .bind(&updated.universes_json)
                .bind(&updated.condition_json)
                .bind(&updated.frequency)
                .bind(&updated.delivery_json)
                .bind(updated.enabled)
                .bind(updated.snoozed_until)
                .bind(updated.updated_at)
                .bind(owner)
                .bind(id)
                .execute(ex)
                .await?;
        });

        Ok(Some(updated))
    }

    async fn delete_rule(&self, owner: &str, id: &str) -> Result<bool, AlertStoreError> {
        let sql = "DELETE FROM alert_rules WHERE owner_id = $1 AND id = $2";
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(sql)
                .bind(owner)
                .bind(id)
                .execute(ex)
                .await?
                .rows_affected()
        });
        Ok(affected > 0)
    }

    async fn snooze_rule(
        &self,
        owner: &str,
        id: &str,
        until: Option<DateTime<Utc>>,
        updated_at: DateTime<Utc>,
    ) -> Result<Option<StoredAlertRule>, AlertStoreError> {
        let sql = "UPDATE alert_rules
            SET snoozed_until = $1, updated_at = $2
            WHERE owner_id = $3 AND id = $4";
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(sql)
                .bind(until)
                .bind(updated_at)
                .bind(owner)
                .bind(id)
                .execute(ex)
                .await?
                .rows_affected()
        });
        if affected == 0 {
            return Ok(None);
        }
        self.get_rule(owner, id).await
    }

    async fn load_rule_state(&self, rule_id: &str) -> Result<Vec<String>, AlertStoreError> {
        let sql = "SELECT matched_instruments_json FROM alert_rule_state WHERE rule_id = $1";
        with_executor!(&self.db, |ex| {
            let row = sqlx::query(sql).bind(rule_id).fetch_optional(ex).await?;
            let Some(row) = row else {
                return Ok(Vec::new());
            };
            let raw: String = row.try_get("matched_instruments_json")?;
            let instruments: Vec<String> = serde_json::from_str(&raw)?;
            Ok(instruments)
        })
    }

    async fn save_rule_state(
        &self,
        rule_id: &str,
        matched_instruments: &[String],
        updated_at: DateTime<Utc>,
    ) -> Result<(), AlertStoreError> {
        let json = serde_json::to_string(matched_instruments)?;
        let sql =
            "INSERT INTO alert_rule_state (rule_id, owner_id, matched_instruments_json, updated_at)
            SELECT id, owner_id, $2, $3 FROM alert_rules WHERE id = $1
            ON CONFLICT (rule_id) DO UPDATE SET
                matched_instruments_json = excluded.matched_instruments_json,
                updated_at = excluded.updated_at";
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(sql)
                .bind(rule_id)
                .bind(&json)
                .bind(updated_at)
                .execute(ex)
                .await?
                .rows_affected()
        });
        if affected == 0 {
            return Err(AlertStoreError::NotFound(rule_id.to_string()));
        }
        Ok(())
    }

    async fn record_event(&self, event: &StoredAlertEvent) -> Result<(), AlertStoreError> {
        let matched_universes_json = serde_json::to_string(&event.matched_universes)?;
        let metrics_json = serde_json::to_string(&event.metrics)?;
        let sql = "INSERT INTO alert_events (
                id, rule_id, owner_id, workspace_id, instrument,
                matched_universes_json, trigger_kind, summary, metrics_json,
                observed_at, delivered_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";
        with_executor!(&self.db, |ex| {
            sqlx::query(sql)
                .bind(&event.id)
                .bind(&event.rule_id)
                .bind(&event.owner)
                .bind(&event.workspace_id)
                .bind(&event.instrument)
                .bind(&matched_universes_json)
                .bind(&event.trigger_kind)
                .bind(&event.summary)
                .bind(&metrics_json)
                .bind(event.observed_at)
                .bind(event.delivered_at)
                .execute(ex)
                .await?;
        });
        Ok(())
    }

    async fn list_events(
        &self,
        owner: &str,
        rule_id: Option<&str>,
        workspace_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<StoredAlertEvent>, AlertStoreError> {
        let effective_limit = if limit == 0 {
            DEFAULT_EVENT_LIST_LIMIT
        } else {
            limit.min(MAX_EVENT_LIST_LIMIT)
        } as i64;

        with_executor!(&self.db, |ex| {
            let mut qb = QueryBuilder::new(
                "SELECT id, rule_id, owner_id, workspace_id, instrument, \
                 matched_universes_json, trigger_kind, summary, metrics_json, \
                 observed_at, delivered_at \
                 FROM alert_events WHERE owner_id = ",
            );
            qb.push_bind(owner);
            if let Some(rid) = rule_id {
                qb.push(" AND rule_id = ");
                qb.push_bind(rid);
            }
            if let Some(ws) = workspace_id {
                qb.push(" AND workspace_id = ");
                qb.push_bind(ws);
            }
            qb.push(" ORDER BY observed_at DESC, id DESC LIMIT ");
            qb.push_bind(effective_limit);
            let rows = qb.build().fetch_all(ex).await?;
            rows.iter().map(event_from_row).collect()
        })
    }

    async fn get_digest_prefs(
        &self,
        owner: &str,
    ) -> Result<Option<StoredDigestPrefs>, AlertStoreError> {
        let sql = "SELECT owner_id, mode, channels_json, quiet_start_ist, quiet_end_ist, updated_at
            FROM alert_notification_prefs WHERE owner_id = $1";
        with_executor!(&self.db, |ex| {
            let row = sqlx::query(sql).bind(owner).fetch_optional(ex).await?;
            let Some(row) = row else {
                return Ok(None);
            };
            Ok(Some(StoredDigestPrefs {
                owner: row.try_get("owner_id")?,
                mode: row.try_get("mode")?,
                channels_json: row.try_get("channels_json")?,
                quiet_start_ist: row.try_get("quiet_start_ist")?,
                quiet_end_ist: row.try_get("quiet_end_ist")?,
                updated_at: row.try_get("updated_at")?,
            }))
        })
    }

    async fn save_digest_prefs(
        &self,
        owner: &str,
        prefs: &StoredDigestPrefs,
    ) -> Result<(), AlertStoreError> {
        if prefs.owner != owner {
            return Err(AlertStoreError::InvalidInput(
                "prefs.owner must match owner".to_string(),
            ));
        }
        let sql = "INSERT INTO alert_notification_prefs (
                owner_id, mode, channels_json, quiet_start_ist, quiet_end_ist, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (owner_id) DO UPDATE SET
                mode = excluded.mode,
                channels_json = excluded.channels_json,
                quiet_start_ist = excluded.quiet_start_ist,
                quiet_end_ist = excluded.quiet_end_ist,
                updated_at = excluded.updated_at";
        with_executor!(&self.db, |ex| {
            sqlx::query(sql)
                .bind(owner)
                .bind(&prefs.mode)
                .bind(&prefs.channels_json)
                .bind(&prefs.quiet_start_ist)
                .bind(&prefs.quiet_end_ist)
                .bind(prefs.updated_at)
                .execute(ex)
                .await?;
        });
        Ok(())
    }

    async fn enqueue_digest(
        &self,
        id: &str,
        owner: &str,
        event_id: &str,
        delivery_mode: &str,
        enqueued_at: DateTime<Utc>,
    ) -> Result<(), AlertStoreError> {
        let sql = "INSERT INTO alert_digest_queue (
                id, owner_id, event_id, delivery_mode, enqueued_at, sent_at
            ) VALUES ($1, $2, $3, $4, $5, NULL)";
        with_executor!(&self.db, |ex| {
            sqlx::query(sql)
                .bind(id)
                .bind(owner)
                .bind(event_id)
                .bind(delivery_mode)
                .bind(enqueued_at)
                .execute(ex)
                .await?;
        });
        Ok(())
    }

    async fn list_pending_digests(
        &self,
        owner: &str,
    ) -> Result<Vec<StoredDigestQueueEntry>, AlertStoreError> {
        let sql = "SELECT
                q.id AS q_id,
                q.owner_id AS q_owner_id,
                q.event_id AS q_event_id,
                q.delivery_mode AS q_delivery_mode,
                q.enqueued_at AS q_enqueued_at,
                q.sent_at AS q_sent_at,
                e.id,
                e.rule_id,
                e.owner_id,
                e.workspace_id,
                e.instrument,
                e.matched_universes_json,
                e.trigger_kind,
                e.summary,
                e.metrics_json,
                e.observed_at,
                e.delivered_at
            FROM alert_digest_queue q
            INNER JOIN alert_events e ON e.id = q.event_id AND e.owner_id = q.owner_id
            WHERE q.owner_id = $1 AND q.sent_at IS NULL
            ORDER BY q.enqueued_at ASC, q.id ASC";

        with_executor!(&self.db, |ex| {
            let rows = sqlx::query(sql).bind(owner).fetch_all(ex).await?;
            let mut out = Vec::with_capacity(rows.len());
            for row in &rows {
                let event = event_from_row(row)?;
                out.push(StoredDigestQueueEntry {
                    id: row.try_get("q_id")?,
                    owner: row.try_get("q_owner_id")?,
                    event_id: row.try_get("q_event_id")?,
                    delivery_mode: row.try_get("q_delivery_mode")?,
                    enqueued_at: row.try_get("q_enqueued_at")?,
                    sent_at: row.try_get("q_sent_at")?,
                    event,
                });
            }
            Ok(out)
        })
    }
}
