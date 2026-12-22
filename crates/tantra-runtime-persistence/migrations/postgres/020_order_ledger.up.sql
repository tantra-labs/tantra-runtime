-- Durable REST order ledger: first answer per idempotency key (runtime gap 0021, plan 0018).
CREATE TABLE IF NOT EXISTS order_ledger (
    ledger_id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    order_json TEXT NOT NULL,
    refusal_json TEXT,
    terminal BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_order_ledger_terminal ON order_ledger(terminal, updated_at);
