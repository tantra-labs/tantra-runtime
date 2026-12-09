CREATE TABLE IF NOT EXISTS risk_snapshots (
    gate_id TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    taken_at TEXT NOT NULL,
    snapshot_json TEXT NOT NULL
);
