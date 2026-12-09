-- Durable optimistic-concurrency versions (runtime gap 0057).
ALTER TABLE orders ADD COLUMN version BIGINT NOT NULL DEFAULT 0;
ALTER TABLE traders ADD COLUMN version BIGINT NOT NULL DEFAULT 0;
