-- Queryable intent classification for atomic pending-intent caps (chat trade intents).
ALTER TABLE scheduled_jobs ADD COLUMN IF NOT EXISTS kind TEXT;
ALTER TABLE scheduled_jobs ADD COLUMN IF NOT EXISTS session_id TEXT;
UPDATE scheduled_jobs
   SET kind = spec_json::json #>> '{metadata,kind}',
       session_id = spec_json::json #>> '{metadata,session_id}';
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_pending_kind ON scheduled_jobs(status, kind, session_id);
