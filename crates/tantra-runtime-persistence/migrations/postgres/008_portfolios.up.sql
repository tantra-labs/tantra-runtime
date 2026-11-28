-- Per-caller portfolio document (plan 0014 A2, gap 0040), normalized.
--
-- Decimals are stored as TEXT on BOTH backends, deliberately departing from this crate's
-- DECIMAL(30,16) convention on PostgreSQL: the document must round-trip value AND scale
-- exactly (123.4500 stays 123.4500), and a fixed-scale numeric column would normalize it.
-- Timestamps are TIMESTAMPTZ here (TEXT on SQLite, as in 005_positions).
CREATE TABLE IF NOT EXISTS portfolios (
    caller_id TEXT NOT NULL,
    portfolio_id TEXT NOT NULL,
    revision BIGINT NOT NULL,
    base_currency TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (caller_id, portfolio_id)
);

CREATE TABLE IF NOT EXISTS portfolio_accounts (
    caller_id TEXT NOT NULL,
    portfolio_id TEXT NOT NULL,
    ordinal BIGINT NOT NULL,
    account_id TEXT NOT NULL,
    name TEXT NOT NULL,
    mode TEXT NOT NULL,
    source TEXT NOT NULL,
    broker TEXT NULL,
    currency TEXT NOT NULL,
    cash TEXT NOT NULL,
    cash_currency TEXT NOT NULL,
    leverage TEXT NOT NULL,
    margin_used TEXT NOT NULL,
    margin_used_currency TEXT NOT NULL,
    margin_available TEXT NOT NULL,
    margin_available_currency TEXT NOT NULL,
    greeks TEXT NULL,
    PRIMARY KEY (caller_id, portfolio_id, ordinal),
    FOREIGN KEY (caller_id, portfolio_id) REFERENCES portfolios (caller_id, portfolio_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_tax_lots (
    caller_id TEXT NOT NULL,
    portfolio_id TEXT NOT NULL,
    account_ordinal BIGINT NOT NULL,
    ordinal BIGINT NOT NULL,
    instrument TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity TEXT NOT NULL,
    avg_price TEXT NOT NULL,
    unrealized_pnl TEXT NOT NULL,
    unrealized_currency TEXT NOT NULL,
    realized_pnl TEXT NOT NULL,
    realized_currency TEXT NOT NULL,
    product TEXT NOT NULL,
    group_name TEXT NULL,
    tags TEXT NOT NULL,
    strategy_id TEXT NULL,
    PRIMARY KEY (caller_id, portfolio_id, account_ordinal, ordinal),
    FOREIGN KEY (caller_id, portfolio_id) REFERENCES portfolios (caller_id, portfolio_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_trades (
    caller_id TEXT NOT NULL,
    portfolio_id TEXT NOT NULL,
    ordinal BIGINT NOT NULL,
    fill TEXT NOT NULL,
    PRIMARY KEY (caller_id, portfolio_id, ordinal),
    FOREIGN KEY (caller_id, portfolio_id) REFERENCES portfolios (caller_id, portfolio_id) ON DELETE CASCADE
);
