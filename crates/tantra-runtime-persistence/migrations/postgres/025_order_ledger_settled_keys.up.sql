-- Gap 0065 item 16: tombstones of settled ledger keys, so a key resent after settlement is refused, not placed again.
CREATE TABLE IF NOT EXISTS order_ledger_settled_keys (
    ledger_id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    settled_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS order_ledger_settled_keys_settled_at
    ON order_ledger_settled_keys (settled_at);
