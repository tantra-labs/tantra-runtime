-- Portfolio document extras (plan 0015): metadata JSON, cash ledger and manual order blotter.
-- Rows hold one JSON document per entry, like portfolio_trades.
ALTER TABLE portfolios ADD COLUMN meta TEXT NOT NULL DEFAULT '{}';

CREATE TABLE IF NOT EXISTS portfolio_cash_ledger (
    caller_id TEXT NOT NULL,
    portfolio_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    entry TEXT NOT NULL,
    PRIMARY KEY (caller_id, portfolio_id, ordinal),
    FOREIGN KEY (caller_id, portfolio_id) REFERENCES portfolios (caller_id, portfolio_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_orders (
    caller_id TEXT NOT NULL,
    portfolio_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    order_record TEXT NOT NULL,
    PRIMARY KEY (caller_id, portfolio_id, ordinal),
    FOREIGN KEY (caller_id, portfolio_id) REFERENCES portfolios (caller_id, portfolio_id) ON DELETE CASCADE
);
