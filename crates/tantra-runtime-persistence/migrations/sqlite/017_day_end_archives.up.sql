-- Append-only day-end archives (journal snapshots, archived orders), gap 0058 (d).
CREATE TABLE IF NOT EXISTS day_end_archives (
    kind TEXT NOT NULL,
    scope TEXT NOT NULL,
    as_of TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    item_count INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY (kind, scope, as_of)
);
