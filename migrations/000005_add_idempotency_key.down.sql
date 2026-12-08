ALTER TABLE tasks
DROP CONSTRAINT IF EXISTS uq_tasks_idempotency_key,
DROP COLUMN IF EXISTS idempotency_key;
