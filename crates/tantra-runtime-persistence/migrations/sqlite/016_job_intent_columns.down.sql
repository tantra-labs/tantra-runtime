DROP INDEX IF EXISTS idx_scheduled_jobs_pending_kind;
ALTER TABLE scheduled_jobs DROP COLUMN session_id;
ALTER TABLE scheduled_jobs DROP COLUMN kind;
