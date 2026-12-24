-- Gap 0066: false from the claim until the first save after submit, so a replay can tell an order that was never sent.
ALTER TABLE order_ledger ADD COLUMN submitted BOOLEAN NOT NULL DEFAULT TRUE;
