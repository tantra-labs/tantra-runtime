-- Durable operator approval queue (runtime gap 0021). Wall-clock timestamps, restart-safe.
CREATE TABLE IF NOT EXISTS approval_queue (
    queue_id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    request_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    queued_at TEXT NOT NULL,
    decided_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_approval_queue_status ON approval_queue(status, queued_at);
