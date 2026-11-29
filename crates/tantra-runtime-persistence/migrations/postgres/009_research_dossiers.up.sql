-- Plan 0014 B1, gap 0041: per-caller verifiable research dossiers.
-- JSON text keeps decimals as strings; the core type re-validates on read.
CREATE TABLE IF NOT EXISTS research_dossiers (
    caller_id TEXT NOT NULL,
    dossier_id TEXT NOT NULL,
    use_case TEXT NOT NULL,
    claimed_status TEXT NOT NULL,
    server_status TEXT NOT NULL,
    question TEXT NOT NULL,
    dossier_json TEXT NOT NULL,
    check_json TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (caller_id, dossier_id)
);
CREATE INDEX IF NOT EXISTS research_dossiers_caller_created ON research_dossiers (caller_id, created_at);
