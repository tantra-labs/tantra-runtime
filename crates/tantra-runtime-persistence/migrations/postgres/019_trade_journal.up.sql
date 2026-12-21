-- Durable per-owner trade journal: accounts, closed trades, daily notes.
CREATE TABLE IF NOT EXISTS trade_journal_accounts (
    owner TEXT NOT NULL,
    account_id TEXT COLLATE "C" NOT NULL,
    schema_version BIGINT NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY (owner, account_id)
);
CREATE TABLE IF NOT EXISTS trade_journal_trades (
    owner TEXT NOT NULL,
    trade_id TEXT COLLATE "C" NOT NULL,
    exit_date TEXT COLLATE "C" NOT NULL,
    schema_version BIGINT NOT NULL,
    payload_json TEXT NOT NULL,
    annotation_json TEXT NOT NULL,
    PRIMARY KEY (owner, trade_id)
);
CREATE INDEX IF NOT EXISTS idx_trade_journal_trades_exit
    ON trade_journal_trades (owner, exit_date, trade_id);
CREATE TABLE IF NOT EXISTS trade_journal_notes (
    owner TEXT NOT NULL,
    account_id TEXT COLLATE "C" NOT NULL,
    day TEXT COLLATE "C" NOT NULL,
    note_text TEXT NOT NULL,
    PRIMARY KEY (owner, account_id, day)
);
