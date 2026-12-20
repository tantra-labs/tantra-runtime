-- Multi-process durable job registry with atomic lease fencing (runtime gap 0032).
CREATE TABLE IF NOT EXISTS scheduled_jobs (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'Active',
    enabled INTEGER NOT NULL DEFAULT 1,
    fencing_counter BIGINT NOT NULL DEFAULT 0,
    lease_id TEXT,
    lease_worker_id TEXT,
    lease_granted_at TEXT,
    lease_expires_at TEXT,
    lease_expires_at_ms BIGINT,
    lease_ttl_secs BIGINT,
    created_at TEXT NOT NULL,
    last_run_at TEXT,
    next_run_at TEXT,
    spec_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_status ON scheduled_jobs(status, created_at);
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_lease_expiry ON scheduled_jobs(lease_expires_at_ms);
