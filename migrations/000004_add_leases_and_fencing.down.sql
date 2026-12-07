DROP INDEX IF EXISTS idx_tasks_expired_leases;

ALTER TABLE tasks
DROP COLUMN IF EXISTS fencing_token,
DROP COLUMN IF EXISTS lease_expires_at,
DROP COLUMN IF EXISTS worker_id;
