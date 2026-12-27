-- Single-session broker lease fencing and shared DB-backed rate limits (Plan 0028 Phase D).

CREATE TABLE IF NOT EXISTS session_leases (
    broker TEXT NOT NULL,
    api_key_id TEXT NOT NULL,
    holder TEXT NOT NULL,
    epoch BIGINT NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY (broker, api_key_id)
);

CREATE TABLE IF NOT EXISTS shared_rate_limits (
    broker TEXT NOT NULL,
    account_id TEXT NOT NULL,
    rate_class TEXT NOT NULL,
    window_start_ms BIGINT NOT NULL,
    tokens_remaining TEXT NOT NULL,
    PRIMARY KEY (broker, account_id, rate_class)
);
