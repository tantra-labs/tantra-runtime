-- Append-only portfolio event log (fills, corporate actions), gap 0036.
CREATE TABLE IF NOT EXISTS portfolio_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    scope TEXT NOT NULL,
    kind TEXT NOT NULL,
    event_key TEXT,
    payload_json TEXT NOT NULL,
    archived INTEGER NOT NULL DEFAULT 0,
    UNIQUE (scope, event_key)
);
CREATE INDEX IF NOT EXISTS idx_portfolio_events_scope_id ON portfolio_events (scope, id);
