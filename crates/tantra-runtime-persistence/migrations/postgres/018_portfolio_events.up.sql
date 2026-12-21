-- Append-only portfolio event log (fills, corporate actions), gap 0036.
CREATE TABLE IF NOT EXISTS portfolio_events (
    id BIGSERIAL PRIMARY KEY,
    scope TEXT NOT NULL,
    kind TEXT NOT NULL,
    event_key TEXT,
    payload_json TEXT NOT NULL,
    archived BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (scope, event_key)
);
CREATE INDEX IF NOT EXISTS idx_portfolio_events_scope_id ON portfolio_events (scope, id);
