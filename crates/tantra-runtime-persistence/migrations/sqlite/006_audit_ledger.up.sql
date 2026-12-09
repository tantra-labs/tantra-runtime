-- SEBI regulatory audit ledger: append-only and hash-chained (runtime gap 0033).
-- Same logical shape on SQLite and PostgreSQL; BEFORE UPDATE/DELETE triggers raise.
CREATE TABLE IF NOT EXISTS sebi_audit_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_ms INTEGER NOT NULL,
    timestamp_utc TEXT NOT NULL,
    event_type TEXT NOT NULL,
    algo_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    client_order_id TEXT NOT NULL,
    broker_order_id TEXT,
    exchange_order_id TEXT,
    instrument TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    quantity TEXT NOT NULL,
    price TEXT,
    status TEXT NOT NULL,
    refusal_reason TEXT,
    latency_us INTEGER,
    metadata_json TEXT,
    prev_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_sebi_audit_prev_hash ON sebi_audit_ledger(prev_hash);
CREATE INDEX IF NOT EXISTS idx_sebi_audit_algo ON sebi_audit_ledger(algo_id);
CREATE INDEX IF NOT EXISTS idx_sebi_audit_correlation ON sebi_audit_ledger(correlation_id);
CREATE INDEX IF NOT EXISTS idx_sebi_audit_ts ON sebi_audit_ledger(timestamp_ms);
CREATE INDEX IF NOT EXISTS idx_sebi_audit_event ON sebi_audit_ledger(event_type);

CREATE TRIGGER IF NOT EXISTS sebi_audit_ledger_no_update
BEFORE UPDATE ON sebi_audit_ledger
BEGIN
    SELECT RAISE(ABORT, 'sebi_audit_ledger is append-only: UPDATE forbidden');
END;

CREATE TRIGGER IF NOT EXISTS sebi_audit_ledger_no_delete
BEFORE DELETE ON sebi_audit_ledger
BEGIN
    SELECT RAISE(ABORT, 'sebi_audit_ledger is append-only: DELETE forbidden');
END;
