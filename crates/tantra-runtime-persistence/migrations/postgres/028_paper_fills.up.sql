CREATE TABLE IF NOT EXISTS paper_fills (
    seq BIGSERIAL PRIMARY KEY,
    fill_id TEXT NOT NULL UNIQUE,
    account_id TEXT NOT NULL,
    executed_at TIMESTAMPTZ NOT NULL,
    schema_version BIGINT NOT NULL,
    payload_json TEXT NOT NULL
);
