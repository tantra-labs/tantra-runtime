-- Queryable intent classification for atomic pending-intent caps (chat trade intents).
ALTER TABLE scheduled_jobs ADD COLUMN kind TEXT;
ALTER TABLE scheduled_jobs ADD COLUMN session_id TEXT;
UPDATE scheduled_jobs
   SET kind = json_extract(spec_json, '$.metadata.kind'),
       session_id = json_extract(spec_json, '$.metadata.session_id');
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_pending_kind ON scheduled_jobs(status, kind, session_id);
