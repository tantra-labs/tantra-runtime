CREATE TABLE IF NOT EXISTS risk_snapshots (
    gate_id TEXT PRIMARY KEY,
    version BIGINT NOT NULL,
    taken_at TIMESTAMPTZ NOT NULL,
    snapshot_json TEXT NOT NULL
);
