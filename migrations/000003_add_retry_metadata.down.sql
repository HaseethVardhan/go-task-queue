DROP INDEX IF EXISTS idx_tasks_claim;

ALTER TABLE tasks
DROP COLUMN IF EXISTS last_attempt_at,
DROP COLUMN IF EXISTS last_error,
DROP COLUMN IF EXISTS available_at,
DROP COLUMN IF EXISTS attempts;
