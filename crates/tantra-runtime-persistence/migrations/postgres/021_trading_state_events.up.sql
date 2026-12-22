-- Operator trading-state events, so a change reaches every replica (runtime gap 0021, plan 0018 E).
CREATE TABLE IF NOT EXISTS trading_state_events (
    id BIGSERIAL PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('active', 'reducing', 'halted')),
    reason TEXT,
    actor TEXT,
    origin TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_trading_state_events_created ON trading_state_events(created_at);
