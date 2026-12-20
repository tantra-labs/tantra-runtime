DROP INDEX IF EXISTS idx_scheduled_jobs_pending_kind;
ALTER TABLE scheduled_jobs DROP COLUMN IF EXISTS session_id;
ALTER TABLE scheduled_jobs DROP COLUMN IF EXISTS kind;
