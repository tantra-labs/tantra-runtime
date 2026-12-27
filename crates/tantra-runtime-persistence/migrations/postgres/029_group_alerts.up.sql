-- Group-level alert rules, diff state, events, digest queue, and notification preferences.

CREATE TABLE IF NOT EXISTS alert_rules (
    id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    workspace_id TEXT NULL,
    name TEXT NOT NULL,
    universes_json TEXT NOT NULL,
    condition_json TEXT NOT NULL,
    frequency TEXT NOT NULL,
    delivery_json TEXT NOT NULL,
    enabled BOOLEAN NOT NULL,
    snoozed_until TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alert_rules_owner
    ON alert_rules (owner_id, workspace_id, enabled);

CREATE TABLE IF NOT EXISTS alert_rule_state (
    rule_id TEXT PRIMARY KEY REFERENCES alert_rules(id) ON DELETE CASCADE,
    owner_id TEXT NOT NULL,
    matched_instruments_json TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alert_rule_state_owner
    ON alert_rule_state (owner_id);

CREATE TABLE IF NOT EXISTS alert_events (
    id TEXT PRIMARY KEY,
    rule_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    workspace_id TEXT NULL,
    instrument TEXT NOT NULL,
    matched_universes_json TEXT NOT NULL,
    trigger_kind TEXT NOT NULL,
    summary TEXT NOT NULL,
    metrics_json TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    delivered_at TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_alert_events_owner_observed
    ON alert_events (owner_id, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_alert_events_owner_rule
    ON alert_events (owner_id, rule_id, observed_at DESC);

CREATE TABLE IF NOT EXISTS alert_digest_queue (
    id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    event_id TEXT NOT NULL REFERENCES alert_events(id) ON DELETE CASCADE,
    delivery_mode TEXT NOT NULL,
    enqueued_at TIMESTAMPTZ NOT NULL,
    sent_at TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_alert_digest_queue_owner_pending
    ON alert_digest_queue (owner_id, sent_at, enqueued_at);

CREATE TABLE IF NOT EXISTS alert_notification_prefs (
    owner_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    channels_json TEXT NOT NULL,
    quiet_start_ist TEXT NULL,
    quiet_end_ist TEXT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
