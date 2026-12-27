//! Pure DTOs for group-level alert rules, events, presets, and digest preferences
//! (`tantra-runtime` plan 0007 / Step 35).

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tantra_core::InstrumentId;

/// Target universe evaluated by an alert rule.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UniverseTarget {
    /// Instruments held in a user portfolio.
    Portfolio {
        /// Portfolio identifier.
        id: String,
    },
    /// Instruments tracked in a user watchlist.
    Watchlist {
        /// Watchlist identifier.
        id: String,
    },
    /// Constituents of a named index (e.g. `nifty50`).
    Index {
        /// Canonical index identifier.
        index_id: String,
    },
    /// Constituents of a named sector.
    Sector {
        /// Sector name or identifier.
        sector: String,
    },
    /// Explicit list of instruments.
    Explicit {
        /// Instruments to monitor.
        instruments: Vec<InstrumentId>,
    },
}

/// Edge transition semantics for screen-based alerts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EdgeTrigger {
    /// Fire when an instrument enters the screen match set.
    Enter,
    /// Fire when an instrument exits the screen match set.
    Exit,
    /// Fire on both entry and exit transitions.
    Both,
    /// Fire for every instrument currently matching the screen.
    Level,
}

/// Evaluation cadence for an alert rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AlertFrequency {
    /// Every 15 minutes.
    M15,
    /// Every 30 minutes.
    M30,
    /// Every hour.
    H1,
    /// Once per trading day.
    Daily,
}

/// Screen definition referenced by a [`AlertCondition::ScreenEdge`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScreenSource {
    /// Named built-in or saved screener preset.
    Preset {
        /// Preset identifier.
        preset_id: String,
    },
    /// Inline screener filter specification.
    Inline {
        /// Opaque filter JSON payload validated by the screener engine.
        filters: serde_json::Value,
    },
}

/// Fundamental / corporate event kinds monitored by [`AlertCondition::EventMatch`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AlertEventKind {
    /// Quarterly/annual financial results declared.
    ResultsDeclared,
    /// Upcoming results calendar notice.
    UpcomingResults,
    /// Dividend, split, bonus, or rights issue corporate action.
    CorporateAction,
    /// Exchange corporate filing / announcement.
    CorporateAnnouncement,
    /// Earnings conference call scheduled or transcript published.
    EarningsCall,
    /// New research report or dossier published.
    ResearchReport,
    /// Exchange block or bulk deal reported.
    BlockBulkDeal,
    /// Insider / SAST disclosure reported.
    InsiderSastDeal,
    /// Quality-Value-Momentum regime transition.
    QvmTransition,
}

/// Trigger condition evaluated against the rule's target universes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AlertCondition {
    /// Screener membership edge or level condition.
    ScreenEdge {
        /// Screener preset or inline filter definition.
        screen: ScreenSource,
        /// Edge/level trigger mode.
        trigger: EdgeTrigger,
    },
    /// Corporate/fundamental event stream match.
    EventMatch {
        /// Event kinds to match.
        event_kinds: Vec<AlertEventKind>,
        /// Optional subset of instruments to restrict matching to.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        symbol_filter: Option<Vec<InstrumentId>>,
    },
}

/// Delivery cadence for triggered alerts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryMode {
    /// Deliver immediately as events occur.
    Live,
    /// Batch into an hourly digest.
    HourlyDigest,
    /// Batch into a daily digest.
    DailyDigest,
    /// Batch into an end-of-day summary.
    EodSummary,
}

/// Notification transport channel.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NotificationChannel {
    /// In-app WebSocket stream.
    InAppWs,
    /// Outbound HTTP webhook URL.
    Webhook {
        /// Destination webhook URL.
        url: String,
    },
    /// Outbound email address.
    Email {
        /// Destination email address.
        address: String,
    },
}

/// Delivery policy attached to an alert rule.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DeliveryPolicy {
    /// Live vs digest delivery mode.
    pub mode: DeliveryMode,
    /// Target notification channels.
    #[serde(default)]
    pub channels: Vec<NotificationChannel>,
    /// Minimum cooldown between repeated alerts for the same instrument, in seconds.
    #[serde(default)]
    pub cooldown_secs: u64,
}

/// Persisted group alert rule DTO.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AlertRuleDto {
    /// Unique rule identifier.
    pub id: String,
    /// Owning caller/user identifier.
    pub owner: String,
    /// Optional workspace scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Human-readable rule name.
    pub name: String,
    /// Target universes evaluated by this rule.
    pub universes: Vec<UniverseTarget>,
    /// Trigger condition.
    pub condition: AlertCondition,
    /// Evaluation frequency.
    pub frequency: AlertFrequency,
    /// Delivery policy.
    pub delivery: DeliveryPolicy,
    /// Whether the rule is currently active.
    pub enabled: bool,
    /// Optional snooze expiry timestamp (UTC).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snoozed_until: Option<DateTime<Utc>>,
    /// Creation timestamp (UTC).
    pub created_at: DateTime<Utc>,
    /// Last update timestamp (UTC).
    pub updated_at: DateTime<Utc>,
}

fn default_true() -> bool {
    true
}

/// Request payload to create a new alert rule.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateAlertRuleRequest {
    /// Human-readable rule name.
    pub name: String,
    /// Optional workspace scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Target universes evaluated by this rule.
    pub universes: Vec<UniverseTarget>,
    /// Trigger condition.
    pub condition: AlertCondition,
    /// Evaluation frequency.
    pub frequency: AlertFrequency,
    /// Delivery policy.
    pub delivery: DeliveryPolicy,
    /// Whether the rule starts enabled (defaults to `true`).
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// Request payload to partially update an existing alert rule.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateAlertRuleRequest {
    /// Updated rule name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Updated workspace scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Updated target universes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub universes: Option<Vec<UniverseTarget>>,
    /// Updated trigger condition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<AlertCondition>,
    /// Updated evaluation frequency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frequency: Option<AlertFrequency>,
    /// Updated delivery policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryPolicy>,
    /// Updated enabled state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Updated snooze expiry timestamp (UTC).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snoozed_until: Option<DateTime<Utc>>,
}

/// Request payload to snooze an alert rule until a timestamp or for N minutes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SnoozeAlertRuleRequest {
    /// Explicit snooze expiry timestamp (UTC).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<DateTime<Utc>>,
    /// Relative snooze duration in minutes from request time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minutes: Option<u32>,
}

/// Recorded alert firing event DTO.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AlertEventDto {
    /// Unique event identifier.
    pub id: String,
    /// Rule identifier that produced this event.
    pub rule_id: String,
    /// Owning caller/user identifier.
    pub owner: String,
    /// Optional workspace scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Matched instrument.
    pub instrument: InstrumentId,
    /// Universe labels that matched the instrument.
    pub matched_universes: Vec<String>,
    /// Trigger kind label (e.g. `enter`, `exit`, `results_declared`).
    pub trigger_kind: String,
    /// Human-readable alert summary.
    pub summary: String,
    /// Exact numeric metrics captured at observation time.
    #[serde(default)]
    pub metrics: BTreeMap<String, Decimal>,
    /// Observation timestamp (UTC).
    pub observed_at: DateTime<Utc>,
    /// Delivery timestamp (UTC), if already dispatched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_at: Option<DateTime<Utc>>,
}

/// Built-in alpha alert preset definition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AlphaAlertPresetDto {
    /// Unique preset identifier.
    pub id: String,
    /// Preset category (e.g. `momentum`, `fundamental`, `events`).
    pub category: String,
    /// Human-readable preset name.
    pub name: String,
    /// Short explanation of what the preset detects.
    pub description: String,
    /// Recommended evaluation frequency.
    pub default_frequency: AlertFrequency,
    /// Preconfigured alert condition.
    pub condition: AlertCondition,
}

/// Request payload to subscribe to a built-in alpha alert pack.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubscribeAlertPackRequest {
    /// Alert pack identifier.
    pub pack_id: String,
    /// Target universes to apply the pack's rules to.
    pub universes: Vec<UniverseTarget>,
    /// Optional workspace scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Optional delivery policy override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryPolicy>,
}

/// User-level notification digest preferences.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DigestPreferencesDto {
    /// Default digest delivery mode.
    pub mode: DeliveryMode,
    /// Configured notification channels.
    #[serde(default)]
    pub channels: Vec<NotificationChannel>,
    /// Optional quiet-hours start in IST (`HH:MM`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiet_start_ist: Option<String>,
    /// Optional quiet-hours end in IST (`HH:MM`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiet_end_ist: Option<String>,
}

/// Response wrapper for listing alert rules.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AlertRulesResponse {
    /// Matching alert rules.
    pub rules: Vec<AlertRuleDto>,
}

/// Response wrapper for listing alert events.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AlertEventsResponse {
    /// Matching alert events.
    pub events: Vec<AlertEventDto>,
}

/// Response wrapper for listing built-in alpha alert presets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AlertPresetsResponse {
    /// Available alpha alert presets.
    pub presets: Vec<AlphaAlertPresetDto>,
}

/// Response wrapper for digest preferences and pending digest items.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AlertDigestsResponse {
    /// User's digest notification preferences.
    pub preferences: DigestPreferencesDto,
    /// Pending alert events queued for digest delivery.
    pub pending: Vec<AlertEventDto>,
}
