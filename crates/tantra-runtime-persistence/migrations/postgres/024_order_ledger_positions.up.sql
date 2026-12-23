-- Gap 0065: settled positions of folded order-ledger rows; quantity is an exact signed decimal as text.
CREATE TABLE IF NOT EXISTS order_ledger_positions (
    owner TEXT NOT NULL,
    instrument_json TEXT NOT NULL,
    quantity TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (owner, instrument_json)
);
