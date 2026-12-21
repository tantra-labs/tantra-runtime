-- Append-only day-end archives (journal snapshots, archived orders), gap 0058 (d).
CREATE TABLE IF NOT EXISTS day_end_archives (
    kind TEXT NOT NULL,
    scope TEXT NOT NULL,
    as_of TIMESTAMPTZ NOT NULL,
    schema_version BIGINT NOT NULL,
    item_count BIGINT NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY (kind, scope, as_of)
);
