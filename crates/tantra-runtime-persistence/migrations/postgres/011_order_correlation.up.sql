-- Durable broker-order-id -> client-order-id correlation (runtime gap 0052).
CREATE TABLE IF NOT EXISTS order_correlation (
    account TEXT NOT NULL,
    broker_order_id TEXT NOT NULL,
    client_order_id TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (account, broker_order_id)
);
